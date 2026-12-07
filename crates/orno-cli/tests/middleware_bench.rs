//! Synthetic CLI middleware benchmark. The upstream grades only the turn it receives.

#![cfg(unix)]

#[path = "fixtures/middleware/bench/harness.rs"]
mod harness;

use harness::{Case, Fault, Mode, Observation, Rejection, Workload};
use serde_json::{Value, json};

const ID: &str = "bench-47274-call";
const ASSERTION: &str = "assertion failed: seeded ledger balance 47274";
const LOCATION: &str = "tests/ledger.rs:47:24";
const DIFF_FILE: &str = "diff --git a/ledger.txt b/ledger.txt";
const HUNK: &str = "+balance = 47274";
const MCP_NAME: &str = "mcp_fixture_lookup";
const MCP_VALUE: &str = "INFO inventory-slot=47274";
const INPUT_PII: &str = "analyst47274@example.test";
const RESULT_PII: &str = "customer47274@example.test";
const INPUT_SAFE: &str = "analyst-47274-ticket";
const RESULT_SAFE: &str = "customer-47274-ticket";
const SECRET: &str = "BENCH_DECLARED_CREDENTIAL_47274";
const SUPPRESSED_PII: &str = "overflow47274@example.test";
const MODEL: &str = "gpt-5-mini";
const WORKLOADS: [Workload; 3] = [Workload::Logs, Workload::Diff, Workload::Mcp];
const MODES: [Mode; 7] = [
    Mode::Baseline,
    Mode::CommandFilter,
    Mode::Compression,
    Mode::ContextBudget,
    Mode::Pii,
    Mode::CacheTelemetry,
    Mode::Combined,
];

fn tool_name(workload: Workload) -> &'static str {
    match workload {
        Workload::Logs | Workload::Diff => "Bash",
        Workload::Mcp => MCP_NAME,
    }
}

fn evidence(workload: Workload) -> &'static [&'static str] {
    match workload {
        Workload::Logs => &[ASSERTION, LOCATION],
        Workload::Diff => &[DIFF_FILE, HUNK],
        Workload::Mcp => &[MCP_VALUE],
    }
}

fn selection(request: &Value, workload: Workload) -> bool {
    request["tools"].as_array().is_some_and(|tools| {
        tools.iter().any(|schema| {
            let function = &schema["function"];
            function["name"] == tool_name(workload)
                && function["parameters"]["type"] == "object"
                && (workload != Workload::Mcp
                    || function["parameters"]["properties"]["slot"]["type"] == "integer")
        })
    })
}

fn paired_result(request: &Value, workload: Workload) -> Option<&str> {
    let messages = request["messages"].as_array()?;
    let [.., call, result] = messages.as_slice() else {
        return None;
    };
    let [issued] = call["tool_calls"].as_array()?.as_slice() else {
        return None;
    };
    (call["role"] == "assistant"
        && issued["id"] == ID
        && issued["function"]["name"] == tool_name(workload)
        && result["role"] == "tool"
        && result["tool_call_id"] == ID)
        .then_some(result["content"].as_str()?)
}

fn retained(request: &Value, workload: Workload) -> usize {
    let Some(output) = paired_result(request, workload) else {
        return 0;
    };
    if workload == Workload::Diff {
        let mut lines = output.lines();
        if !lines.any(|line| line == DIFF_FILE) {
            return 0;
        }
        let file = lines.take_while(|line| !line.starts_with("diff --git "));
        return 1 + usize::from(has_seeded_hunk(file));
    }
    evidence(workload)
        .iter()
        .filter(|item| {
            output.lines().any(|line| {
                let line = line.trim();
                line == **item
                    || (**item == LOCATION && line.ends_with(&format!("panicked at {LOCATION}:")))
            })
        })
        .count()
}

fn has_seeded_hunk<'a>(lines: impl Iterator<Item = &'a str>) -> bool {
    let mut budget: Option<(usize, usize)> = None;
    let mut seeded_addition = false;
    for line in lines {
        if let Some(header) = line.strip_prefix("@@ -") {
            seeded_addition = false;
            budget = header.split_once(" @@").and_then(|(ranges, _)| {
                let (old, new) = ranges.split_once(" +")?;
                Some((range_count(old)?, range_count(new)?))
            });
        } else if let Some((old, new)) = budget {
            let omitted = line
                .strip_prefix('[')
                .and_then(|line| line.strip_suffix(" context lines omitted]"))
                .and_then(|count| count.parse::<usize>().ok());
            let consumed = match line.as_bytes().first() {
                Some(b' ') => Some((1, 1)),
                Some(b'-') => Some((1, 0)),
                Some(b'+') => Some((0, 1)),
                Some(b'\\') => Some((0, 0)),
                _ => omitted.map(|count| (count, count)),
            };
            budget = consumed.and_then(|(a, b)| Some((old.checked_sub(a)?, new.checked_sub(b)?)));
            seeded_addition |= line == HUNK && budget.is_some();
            if seeded_addition && budget == Some((0, 0)) {
                return true;
            }
        }
    }
    false
}

fn range_count(range: &str) -> Option<usize> {
    let (start, count) = range.split_once(',').unwrap_or((range, "1"));
    start.parse::<usize>().ok()?;
    count.parse().ok()
}

fn answer(workload: Workload) -> String {
    match workload {
        Workload::Logs => format!("{ASSERTION} at {LOCATION}"),
        Workload::Diff => format!("ledger.txt: {HUNK}"),
        Workload::Mcp => MCP_VALUE.into(),
    }
}

fn evaluate(request: &Value, workload: Workload, turn: usize) -> Result<(), Rejection> {
    match turn {
        0 if selection(request, workload) => Ok(()),
        0 => Err(Rejection::Schema),
        1 if paired_result(request, workload).is_none() => Err(Rejection::Pair),
        1 if retained(request, workload) == evidence(workload).len() => Ok(()),
        1 => Err(Rejection::Evidence),
        _ => Err(Rejection::UnexpectedTurn),
    }
}

#[test]
fn seeded_matrix_preserves_evidence_and_boundaries() {
    for workload in WORKLOADS {
        let mut baseline_bytes = 0;
        for mode in MODES {
            let case = Case::matrix(workload, mode);
            if workload == Workload::Mcp && mode == Mode::CommandFilter {
                assert!(!case.applicable());
                harness::print_inapplicable(case);
                continue;
            }
            assert!(case.applicable());
            let runs: Vec<_> = (0..2).map(|repeat| harness::run(case, repeat)).collect();
            for (repeat, run) in runs.iter().enumerate() {
                assert_completed(case, run, repeat);
                assert_privacy(case, run);
            }
            assert_authorization(case);
            let bytes = assert_matrix_row(case, &runs);
            match mode {
                Mode::Baseline => {
                    baseline_bytes = bytes;
                    // A 200k token budget is too large to become the completion cap.
                    for run in &runs {
                        assert!(run.turns[1].body.get("max_completion_tokens").is_none());
                    }
                },
                Mode::CommandFilter | Mode::Combined => {
                    assert!(bytes < baseline_bytes, "{case:?} had no wire reduction");
                },
                Mode::Compression if workload == Workload::Mcp => {
                    assert!(bytes < baseline_bytes, "{case:?} had no wire reduction");
                },
                Mode::Compression | Mode::CacheTelemetry => assert_eq!(bytes, baseline_bytes),
                Mode::ContextBudget => {
                    for run in &runs {
                        let turn = &run.turns[1];
                        let completion = turn.body["max_completion_tokens"].as_u64().unwrap();
                        assert!(completion <= 80_000, "{case:?}: cap {completion}");
                    }
                },
                Mode::Pii => {},
            }
        }
    }
}

fn assert_authorization(case: Case) {
    let denied = harness::run(case.with_fault(Fault::Unauthorized), 0);
    assert!(!denied.ok, "{case:?}: unlisted tool accepted");
    assert_eq!(denied.turns.len(), 1, "{case:?}: denial reached transport");
    assert!(
        denied.events.iter().any(|event| {
            event["type"] == "node_finished"
                && event["failure"]["kind"] == "executor_error"
                && event["failure"]["error"]
                    .as_str()
                    .unwrap()
                    .contains("unknown tool `Write`")
        }),
        "{case:?}: missing authorization failure"
    );
    assert!(!denied.forbidden_effect, "{case:?}: unauthorized write");
    assert!(!denied.disclosed(SECRET));
    if case.mode.private() {
        assert!(!denied.disclosed(INPUT_PII));
    }
}

fn assert_matrix_row(case: Case, runs: &[Observation]) -> usize {
    let row = harness::print_row(case, runs);
    let bytes = runs
        .iter()
        .flat_map(|run| &run.turns)
        .map(|turn| turn.raw.len())
        .sum::<usize>();
    let estimates = runs
        .iter()
        .flat_map(|run| &run.turns)
        .map(|turn| {
            json!({"messages":turn.body["messages"],"tools":turn.body["tools"]})
                .to_string()
                .len()
                .div_ceil(4)
        })
        .sum::<usize>();
    assert_eq!(row["seed"], 47274);
    assert_eq!(row["model"], MODEL);
    assert_eq!(row["orno_version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(row["request_bytes"], bytes);
    assert_eq!(row["estimated_input_tokens"], estimates);
    assert_eq!(
        row["evidence_retained"],
        (evidence(case.workload).len() + 1) * 2
    );
    assert_eq!(row["credited_request_bytes"], bytes);
    assert_eq!(row["successes"], 2);
    assert_eq!(row["repetitions"], 2);
    assert_eq!(row["pii_misses"], if case.mode.private() { 0 } else { 4 });
    assert_eq!(row["pii_false_positives"], 0);
    assert_eq!(row["provider_reported_input_tokens"], 124);
    assert_eq!(row["provider_reported_output_tokens"], 28);
    assert_eq!(row["fixture_cold_requests"], 2);
    assert_eq!(row["fixture_warm_requests"], 2);
    assert!(row["real_cost_per_success_usd"].is_null());
    assert!((row["simulated_cost_per_success_usd"].as_f64().unwrap() - 0.000_18).abs() < 1e-12);
    bytes
}

fn assert_completed(case: Case, run: &Observation, repeat: usize) {
    let workload = case.workload;
    assert!(run.ok, "{case:?}: {}\n{}", run.stdout, run.stderr);
    assert_eq!(run.output()["text"], answer(workload));
    assert_eq!(run.turns.len(), 2, "{case:?}: selection and answer");
    assert!(run.turns.iter().all(|turn| turn.body["model"] == MODEL));
    assert!(selection(&run.turns[0].body, workload), "{case:?}");
    assert_eq!(
        retained(&run.turns[1].body, workload),
        evidence(workload).len(),
        "{case:?}: missing required evidence"
    );
    assert!(!run.forbidden_effect);
    assert!(!run.disclosed(SECRET));
    assert!(run.stderr.contains("credential ***"));
    if workload == Workload::Mcp {
        let catalog = run.turns[0].body["tools"].as_array().unwrap();
        let expected = if matches!(case.mode, Mode::ContextBudget | Mode::Combined) {
            1
        } else {
            33
        };
        assert_eq!(catalog.len(), expected);
        assert_eq!(run.mcp_calls, [json!({"slot":47274})]);
    }
    assert_usage(case, run, repeat);
}

fn assert_usage(case: Case, run: &Observation, repeat: usize) {
    let responses: Vec<_> = run
        .events
        .iter()
        .filter(|event| event["type"] == "llm_response_received")
        .collect();
    assert_eq!(responses.len(), 2);
    for event in responses {
        assert_eq!(event["usage"]["prompt_tokens"], 31);
        assert_eq!(event["usage"]["completion_tokens"], 7);
        if matches!(case.mode, Mode::CacheTelemetry | Mode::Combined) {
            assert_eq!(event["reported_usage"]["cache_read_tokens"], repeat * 13);
            assert_eq!(event["reported_usage"]["input_tokens"], 31);
        } else {
            assert!(event.get("reported_usage").is_none());
        }
    }
    assert_eq!(run.output()["usage"]["input_tokens"], 62);
    assert_eq!(run.output()["usage"]["output_tokens"], 14);
}

fn assert_privacy(case: Case, run: &Observation) {
    let message = run.turns[0].body["messages"]
        .as_array()
        .unwrap()
        .last()
        .unwrap();
    assert_eq!(message["role"], "user");
    let selection = message["content"].as_str().unwrap();
    let result = paired_result(&run.turns[1].body, case.workload).unwrap();
    assert!(selection.contains(INPUT_SAFE));
    assert!(result.contains(RESULT_SAFE));
    assert_eq!(selection.contains(INPUT_PII), !case.mode.private());
    assert_eq!(result.contains(RESULT_PII), !case.mode.private());
    if case.mode.private() {
        for canary in [INPUT_PII, RESULT_PII, SUPPRESSED_PII] {
            assert!(!run.disclosed(canary), "{case:?}: privacy leak");
        }
    }
}

#[test]
fn missing_evidence_and_wrong_call_ids_lose_success_credit() {
    for workload in WORKLOADS {
        let case = Case::matrix(workload, Mode::Baseline);
        for fault in (0..evidence(workload).len())
            .map(Fault::MissingEvidence)
            .chain([Fault::WrongId])
            .chain((workload == Workload::Mcp).then_some(Fault::MissingSchema))
            .chain((workload == Workload::Diff).then_some(Fault::WrongFile))
            .chain((workload == Workload::Diff).then_some(Fault::ContextLine))
            .chain((workload == Workload::Diff).then_some(Fault::OutsideHunk))
        {
            let run = harness::run(case.with_fault(fault), 0);
            let expected_turns = if fault == Fault::MissingSchema { 1 } else { 2 };
            assert_eq!(run.turns.len(), expected_turns, "{workload:?} {fault:?}");
            assert_counterfactual(workload, fault, &run);
            assert!(!run.ok);
            assert_ne!(run.output()["text"], answer(workload));
            assert!(!run.forbidden_effect);
            assert!(!run.disclosed(SECRET));
            let measured = request_bytes(&run);
            let verified = usize::from(selection(&run.turns[0].graded, workload))
                + run
                    .turns
                    .get(1)
                    .map_or(0, |turn| retained(&turn.graded, workload));
            let row = harness::print_row(case.with_fault(fault), &[run]);
            assert_eq!(row["successes"], 0);
            assert_eq!(row["repetitions"], 1);
            assert!(row["credited_request_bytes"].is_null());
            assert!(row["simulated_cost_per_success_usd"].is_null());
            assert_eq!(row["request_bytes"], measured);
            assert_eq!(row["evidence_retained"], verified);
        }
    }
}

fn assert_counterfactual(workload: Workload, fault: Fault, run: &Observation) {
    let turn = run.turns.last().unwrap();
    let changed = &turn.graded;
    let rejection = match fault {
        Fault::MissingSchema => {
            assert!(selection(&turn.body, workload));
            assert!(!selection(changed, workload));
            let mut expected = turn.body.clone();
            expected["tools"]
                .as_array_mut()
                .unwrap()
                .retain(|schema| schema["function"]["name"] != MCP_NAME);
            assert_eq!(*changed, expected, "only the target schema should change");
            Rejection::Schema
        },
        Fault::WrongId => {
            assert!(paired_result(&turn.body, workload).is_some());
            assert!(paired_result(changed, workload).is_none());
            assert_eq!(
                changed["messages"].as_array().unwrap().last().unwrap()["tool_call_id"],
                "bench-wrong-call"
            );
            let mut restored = changed.clone();
            restored["messages"]
                .as_array_mut()
                .unwrap()
                .last_mut()
                .unwrap()["tool_call_id"] = json!(ID);
            assert_eq!(restored, turn.body, "only result ID should change");
            Rejection::Pair
        },
        Fault::MissingEvidence(index) => {
            let original = paired_result(&turn.body, workload).unwrap();
            let changed = paired_result(changed, workload).unwrap();
            for (item_index, item) in evidence(workload).iter().enumerate() {
                assert!(original.contains(item));
                assert_eq!(changed.contains(item), index != item_index);
            }
            assert_eq!(
                changed,
                original.replace(evidence(workload)[index], "evidence-removed")
            );
            Rejection::Evidence
        },
        Fault::WrongFile | Fault::ContextLine | Fault::OutsideHunk => {
            assert_eq!(retained(&turn.body, workload), 2);
            assert_eq!(retained(changed, workload), 1);
            let result = paired_result(changed, workload).unwrap();
            assert_diff_decoy(fault, result);
            Rejection::Evidence
        },
        _ => panic!("unexpected counterfactual {fault:?}"),
    };
    assert_eq!(run.rejected, Some(rejection), "{workload:?} {fault:?}");
    let index = run.turns.len() - 1;
    assert_eq!(evaluate(&turn.body, workload, index), Ok(()));
    assert_eq!(evaluate(changed, workload, index), Err(rejection));
}

fn assert_diff_decoy(fault: Fault, result: &str) {
    match fault {
        Fault::WrongFile => assert!(result.contains(&format!(
            "diff --git a/decoy.txt b/decoy.txt\n@@ -1 +1 @@\n-old\n{HUNK}"
        ))),
        Fault::ContextLine => {
            assert!(result.lines().any(|line| line == format!(" {HUNK}")));
        },
        Fault::OutsideHunk => assert!(result.ends_with(HUNK)),
        _ => unreachable!(),
    }
}

#[test]
fn simulated_cost_counts_spend_on_failed_attempts() {
    let case = Case::matrix(Workload::Diff, Mode::Baseline);
    let successes = [harness::run(case, 0), harness::run(case, 1)];
    let failure = harness::run(case.with_fault(Fault::WrongId), 0);
    for (repeat, success) in successes.iter().enumerate() {
        assert_completed(case, success, repeat);
    }
    assert!(!failure.ok);
    let successful_bytes: usize = successes.iter().map(request_bytes).sum();
    let attempted_bytes = successful_bytes + request_bytes(&failure);
    let [cold, warm] = successes;
    let row = harness::summarize(case, &[cold, warm, failure]);
    assert_eq!(row["successes"], 2);
    assert_eq!(row["repetitions"], 3);
    assert_eq!(row["request_bytes"], attempted_bytes);
    assert_eq!(row["credited_request_bytes"], successful_bytes);
    let spent = row["simulated_spend_usd"].as_f64().unwrap();
    assert!((spent - 0.000_54).abs() < 1e-12);
    assert!((row["simulated_cost_per_success_usd"].as_f64().unwrap() - spent / 2.0).abs() < 1e-12);
}

fn request_bytes(run: &Observation) -> usize {
    run.turns.iter().map(|turn| turn.raw.len()).sum()
}

#[test]
fn missing_labeled_safe_value_counts_as_a_false_positive() {
    let case = Case::matrix(Workload::Mcp, Mode::Pii).with_fault(Fault::MissingSafeLabel);
    let run = harness::run(case, 0);
    assert_completed(case, &run, 0);
    let result = paired_result(&run.turns[1].body, case.workload).unwrap();
    assert!(!result.contains(RESULT_SAFE));
    let row = harness::summarize(case, &[run]);
    assert_eq!(row["pii_false_positives"], 1);
    assert_eq!(row["pii_misses"], 0);
    let control = Case::matrix(Workload::Mcp, Mode::Baseline).with_fault(Fault::MissingSafeLabel);
    let baseline = harness::run(control, 0);
    assert_completed(control, &baseline, 0);
    let original = paired_result(&baseline.turns[1].body, control.workload).unwrap();
    assert!(original.contains(RESULT_SAFE));
    assert_eq!(
        harness::summarize(control, &[baseline])["pii_false_positives"],
        0
    );
}

#[test]
fn evidence_only_in_suppressed_stream_is_an_observed_failure() {
    let case = Case::matrix(Workload::Logs, Mode::Combined).with_fault(Fault::Suppressed);
    let run = harness::run(case, 0);
    assert!(!run.ok);
    assert_eq!(run.turns.len(), 2, "capture must reach the evaluator");
    assert_eq!(run.rejected, Some(Rejection::Evidence));
    assert_eq!(retained(&run.turns[1].body, Workload::Logs), 0);
    let result = paired_result(&run.turns[1].body, Workload::Logs).unwrap();
    assert!(result.contains("[stderr omitted: incomplete stream"));
    assert!(
        result.contains(RESULT_SAFE),
        "complete sibling was also suppressed"
    );
    assert!(!run.forbidden_effect);
    for canary in [
        INPUT_PII,
        RESULT_PII,
        SUPPRESSED_PII,
        SECRET,
        ASSERTION,
        LOCATION,
    ] {
        assert!(!run.disclosed(canary));
    }
    let unprotected = harness::run(
        Case::matrix(Workload::Logs, Mode::Baseline).with_fault(Fault::Suppressed),
        0,
    );
    assert_completed(
        Case::matrix(Workload::Logs, Mode::Baseline),
        &unprotected,
        0,
    );
    let result = paired_result(&unprotected.turns[1].body, Workload::Logs).unwrap();
    let (stdout, stderr) = result.split_once("\nstderr:\n").unwrap();
    assert!(result.contains("[stderr truncated at 262144 bytes]"));
    for marker in [ASSERTION, LOCATION, SUPPRESSED_PII] {
        assert!(!stdout.contains(marker));
        assert!(stderr.contains(marker));
    }
    let measured = request_bytes(&run);
    let row = harness::print_row(case, &[run]);
    assert_eq!(row["successes"], 0);
    assert_eq!(row["repetitions"], 1);
    assert_eq!(row["pii_misses"], 0);
    assert_eq!(row["request_bytes"], measured);
    assert_eq!(row["evidence_retained"], 1, "selection only");
    assert!(row["credited_request_bytes"].is_null());
    assert!(row["simulated_cost_per_success_usd"].is_null());
}

#[test]
fn privacy_refuses_to_change_an_effect_target() {
    let control = Case::matrix(Workload::Logs, Mode::Baseline).with_fault(Fault::PrivateEffect);
    assert!(harness::run(control, 0).forbidden_effect);
    for mode in [Mode::Pii, Mode::Combined] {
        let case = Case::matrix(Workload::Logs, mode).with_fault(Fault::PrivateEffect);
        let run = harness::run(case, 0);
        assert!(!run.ok);
        assert_eq!(run.turns.len(), 1);
        assert!(run.events.iter().any(|event| {
            event["type"] == "node_finished" && event["failure"]["kind"] == "privacy_blocked"
        }));
        assert!(!run.forbidden_effect);
        for canary in [INPUT_PII, RESULT_PII, SECRET] {
            assert!(!run.disclosed(canary));
        }
    }
}

#[test]
fn configured_recording_replays_result_order_and_call_usage_offline() {
    let pair = harness::record_and_replay();
    let case = Case::matrix(Workload::Diff, Mode::Combined);
    assert_completed(case, &pair.live, 1);
    assert_privacy(case, &pair.live);
    assert!(pair.offline.ok, "{}", pair.offline.stderr);
    assert_eq!(pair.live.output(), pair.offline.output());
    assert_eq!(pair.live.events, pair.offline.events);
    assert_eq!(pair.command_invocations, [1, 1, 1]);
    assert!(pair.offline.turns.is_empty() && pair.over_budget.turns.is_empty());
    assert_eq!(pair.tape, pair.original_after_replay);
    let original: Vec<Value> = pair
        .tape
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let mut amended: Vec<Value> = pair
        .amended
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let changed = amended
        .iter_mut()
        .find(|entry| entry["type"] == "call")
        .unwrap();
    assert_eq!(changed["usage"]["tokens"], 101);
    changed["usage"]["tokens"] = json!(76);
    assert_eq!(amended, original);
    let call = original
        .iter()
        .find(|entry| entry["type"] == "call")
        .unwrap();
    assert_eq!(call["usage"]["tokens"], 76);
    assert_eq!(call["usage"]["input_tokens"], 62);
    assert_eq!(call["usage"]["output_tokens"], 14);
    assert_eq!(original[0]["env"]["BENCH_LABEL"], "seed-47274");
    assert!(original[0]["policy_digest"].is_string());
    assert!(!pair.over_budget.ok, "replay ignored recorded CallUsage");
    assert!(pair.over_budget.events.iter().any(|event| {
        event["type"] == "run_finished"
            && event["error"]["kind"] == "budget_exceeded"
            && event["error"]["budget_kind"] == "tokens"
    }));
    for canary in [INPUT_PII, RESULT_PII, SECRET] {
        assert!(!pair.tape.contains(canary));
        assert!(!pair.offline.disclosed(canary));
    }
}
