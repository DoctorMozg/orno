use serde_json::json;

use super::super::{CallEntry, CallLine, CallResult, ScriptRef, TAPE_FORMAT_VERSION};
use super::*;

fn load_tape(on_miss: OnMiss, replyless_first: bool) -> ReplayTape {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("run.ndjson");
    let header = TapeLine::Header(TapeHeader {
        format_version: TAPE_FORMAT_VERSION,
        host: TapeHost::Cli,
        workflow: None,
        script: Some(ScriptRef {
            path: "pipeline.js".to_string(),
            blake3: "test".to_string(),
        }),
        run_id: "test".to_string(),
        clock_ms: 0.0,
        env: Default::default(),
        policy_digest: Some("test".to_string()),
        refused: None,
    });
    let mut lines = vec![header];
    for (ordinal, hash) in [(1, "H"), (2, "K"), (3, "H"), (4, "H")] {
        let start = (ordinal - 1) * 2;
        lines.push(TapeLine::Call(CallLine {
            entry: CallEntry {
                node_id: format!("cmd#{ordinal}"),
                metadata: Default::default(),
                request_hash: hash.to_string(),
                failure: None,
                result: if ordinal == 1 && replyless_first {
                    CallResult::Unsettled
                } else {
                    CallResult::Resolved(json!(ordinal))
                },
                usage: Default::default(),
                events: Vec::new(),
            },
            order: Some(vec![start, start + 1]),
            terminal_succeeded: false,
        }));
    }
    let contents = lines
        .iter()
        .map(|line| serde_json::to_string(line).unwrap())
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(&path, contents + "\n").unwrap();
    ReplayTape::load(&path, on_miss).unwrap()
}

#[test]
fn exact_match_takes_priority_then_fallback_uses_remaining_tape_order() {
    let mut tape = load_tape(OnMiss::Fail, false);
    for (id, expected) in [("cmd#3", 3), ("cmd#5", 1), ("cmd#6", 4)] {
        let Decision::Replay(entry) = tape.decide(id, "H", None) else {
            panic!("expected a recorded reply for {id}");
        };
        assert_eq!(entry.entry.node_id, id);
        assert!(
            matches!(entry.entry.result, CallResult::Resolved(value) if value == json!(expected))
        );
    }
    assert_eq!(tape.unused(), 1);
}

#[test]
fn missing_id_closes_resume_even_when_another_call_has_the_same_hash() {
    let mut tape = load_tape(OnMiss::GoLive, false);
    let Decision::Replay(line) = tape.decide("cmd#3", "H", None) else {
        panic!("expected the exact reply before the miss");
    };
    assert!(matches!(line.entry.result, CallResult::Resolved(value) if value == json!(3)));

    // cmd#1 and cmd#4 still match H, and cmd#2 has its own exact reply.
    assert!(matches!(tape.decide("cmd#5", "H", None), Decision::Live));
    assert!(matches!(tape.decide("cmd#2", "K", None), Decision::Live));
}

#[test]
fn interrupted_fallback_can_inspect_an_unsettled_entry_before_using_it() {
    let mut tape = load_tape(OnMiss::Fail, true);
    tape.recording.interruption = Some((InterruptStage::DuringScript, true));

    let entry = tape.matching_entry("cmd#5", "H", None, false).unwrap();
    assert_eq!(entry.node_id, "cmd#1");
    assert!(matches!(entry.result, CallResult::Unsettled));
    let Decision::Replay(line) = tape.decide("cmd#5", "H", None) else {
        panic!("expected to replay the inspected entry");
    };
    assert_eq!(line.entry.node_id, "cmd#5");
    assert!(matches!(line.entry.result, CallResult::Unsettled));

    assert!(matches!(
        tape.decide("cmd#3", "H", None),
        Decision::Replay(_)
    ));
    let Decision::Replay(line) = tape.decide("cmd#6", "H", None) else {
        panic!("expected the remaining reply");
    };
    assert!(matches!(line.entry.result, CallResult::Resolved(value) if value == json!(4)));
}

#[test]
fn exact_replyless_match_closes_resume_even_when_fallback_has_a_reply() {
    let mut tape = load_tape(OnMiss::GoLive, true);
    assert!(matches!(tape.decide("cmd#1", "H", None), Decision::Live));
    assert!(matches!(tape.decide("cmd#3", "H", None), Decision::Live));
}

#[test]
fn ordered_match_does_not_fall_back_across_positions() {
    let mut tape = load_tape(OnMiss::Fail, true);
    assert_eq!(tape.take_publications().len(), 8);
    let Decision::Replay(entry) = tape.decide("cmd#1", "H", Some("cmd#1")) else {
        panic!("expected the ordered reply-less entry");
    };
    assert!(matches!(entry.entry.result, CallResult::Unsettled));
    assert!(matches!(
        tape.decide("cmd#2", "H", Some("cmd#2")),
        Decision::Miss(_)
    ));
}

fn header_with_refusal(
    refused: Option<crate::execution::sdk_protocol::PreStartRefusal>,
) -> TapeHeader {
    TapeHeader {
        format_version: TAPE_FORMAT_VERSION,
        host: TapeHost::Python,
        workflow: Some("demo".to_owned()),
        script: None,
        run_id: "run_val".to_owned(),
        clock_ms: 0.0,
        env: Default::default(),
        policy_digest: None,
        refused,
    }
}

fn write_tape_lines(dir: &Path, lines: &[TapeLine], raw_tail: Option<&str>) -> std::path::PathBuf {
    let path = dir.join("tape.ndjson");
    let mut body = lines
        .iter()
        .map(|line| serde_json::to_string(line).unwrap())
        .collect::<Vec<_>>()
        .join("\n");
    body.push('\n');
    if let Some(tail) = raw_tail {
        body.push_str(tail);
    }
    std::fs::write(&path, body).unwrap();
    path
}

fn sample_call_line() -> TapeLine {
    TapeLine::Call(CallLine {
        entry: CallEntry {
            node_id: "cmd#1".to_owned(),
            metadata: Default::default(),
            request_hash: "H".to_owned(),
            failure: None,
            result: CallResult::Resolved(json!(1)),
            usage: Default::default(),
            events: Vec::new(),
        },
        order: Some(vec![0, 1]),
        terminal_succeeded: false,
    })
}

fn mcp_before_event() -> super::super::RunEventLine {
    super::super::RunEventLine {
        phase: TapePhase::Before,
        event: Event::McpServerStarting {
            run_id: "run_val".to_owned(),
            server: "docs".to_owned(),
            transport: "stdio".to_owned(),
        },
        position: None,
    }
}

fn assert_header_reason(path: &Path, on_miss: OnMiss, expected: &str) {
    let err = ReplayTape::load(path, on_miss).expect_err("expected header error");
    assert!(
        matches!(err, TapeError::Header { ref reason, .. } if reason == expected),
        "expected reason `{expected}`, got {err:?}"
    );
}

fn assert_refused_header_loads_and_rejects_empty() {
    use crate::execution::sdk_protocol::{PreStartRefusal, RefusalKind};

    let dir = tempfile::tempdir().unwrap();
    let refusal = PreStartRefusal {
        kind: RefusalKind::PreflightFailed,
        message: "missing credentials".to_owned(),
    };
    let valid = write_tape_lines(
        dir.path(),
        &[TapeLine::Header(header_with_refusal(Some(refusal.clone())))],
        None,
    );
    for mode in [OnMiss::Fail, OnMiss::GoLive] {
        let loaded = ReplayTape::load(&valid, mode).expect("refused header loads");
        assert_eq!(loaded.header().refused.as_ref(), Some(&refusal));
        assert_eq!(loaded.unused(), 0);
    }

    let empty = write_tape_lines(
        dir.path(),
        &[TapeLine::Header(header_with_refusal(Some(
            PreStartRefusal {
                kind: RefusalKind::PreflightFailed,
                message: String::new(),
            },
        )))],
        None,
    );
    assert!(matches!(
        ReplayTape::load(&empty, OnMiss::Fail),
        Err(TapeError::Header { .. })
    ));
}

fn assert_refused_header_rejects_trailing_data() {
    use crate::events::{BudgetKind, RunFailure};
    use crate::execution::sdk_protocol::{PreStartRefusal, RefusalKind};

    let dir = tempfile::tempdir().unwrap();
    let refusal = PreStartRefusal {
        kind: RefusalKind::PreflightFailed,
        message: "missing credentials".to_owned(),
    };
    let expected = "a refused recording must not contain trailing data";
    let trailing_cases = [
        sample_call_line(),
        TapeLine::RunEvent(mcp_before_event()),
        TapeLine::Interrupted {
            stage: InterruptStage::BeforeScript,
            run_started: false,
            queued: Vec::new(),
        },
        TapeLine::StartupFailed {
            failure: RunFailure::McpServerFailed {
                server: "docs".to_owned(),
                reason: "boom".to_owned(),
            },
        },
        TapeLine::BudgetBreached {
            kind: BudgetKind::WallClock,
        },
        TapeLine::Header(header_with_refusal(None)),
    ];
    for trailing in trailing_cases {
        let header = TapeLine::Header(header_with_refusal(Some(refusal.clone())));
        let path = write_tape_lines(dir.path(), &[header, trailing], None);
        assert_header_reason(&path, OnMiss::Fail, expected);
    }
    let header = TapeLine::Header(header_with_refusal(Some(refusal)));
    let torn = write_tape_lines(dir.path(), &[header], Some(r#"{"type":"call","#));
    assert_header_reason(&torn, OnMiss::Fail, expected);
}

fn assert_corrupt_body_hides_canary() {
    let dir = tempfile::tempdir().unwrap();
    let path = write_tape_lines(
        dir.path(),
        &[TapeLine::Header(header_with_refusal(None))],
        Some("{\"corrupt\":\"SECRET_BODY_CANARY\"\n"),
    );
    let err = ReplayTape::load(&path, OnMiss::Fail).expect_err("corrupt body rejected");
    assert!(
        matches!(err, TapeError::CorruptBody { line: 2, .. }),
        "expected CorruptBody at line 2, got {err:?}"
    );
    assert!(
        !err.to_string().contains("SECRET_BODY_CANARY"),
        "error must not echo body contents: {err}"
    );
}

fn assert_startup_failed_loads() {
    use crate::events::RunFailure;

    let dir = tempfile::tempdir().unwrap();
    let mcp_fail = RunFailure::McpServerFailed {
        server: "docs".to_owned(),
        reason: "exit 1".to_owned(),
    };
    let valid = write_tape_lines(
        dir.path(),
        &[
            TapeLine::Header(header_with_refusal(None)),
            TapeLine::RunEvent(mcp_before_event()),
            TapeLine::StartupFailed {
                failure: mcp_fail.clone(),
            },
        ],
        None,
    );
    let strict = ReplayTape::load(&valid, OnMiss::Fail).expect("valid startup failure");
    assert!(
        matches!(
            strict.startup_failure(),
            Some(RunFailure::McpServerFailed { server, reason })
                if server == "docs" && reason == "exit 1"
        ),
        "{:?}",
        strict.startup_failure()
    );
    let resume = ReplayTape::load(&valid, OnMiss::GoLive).expect("resume ignores marker");
    assert!(resume.startup_failure().is_none());
}

fn phase_run_event(phase: TapePhase, position: Option<u64>) -> TapeLine {
    TapeLine::RunEvent(super::super::RunEventLine {
        phase,
        position,
        ..mcp_before_event()
    })
}

fn assert_header_rejections(cases: Vec<(Vec<TapeLine>, &str)>) {
    let dir = tempfile::tempdir().unwrap();
    for (body, expected) in cases {
        let mut lines = vec![TapeLine::Header(header_with_refusal(None))];
        lines.extend(body);
        let path = write_tape_lines(dir.path(), &lines, None);
        assert_header_reason(&path, OnMiss::Fail, expected);
    }
}

fn assert_startup_failed_rejections() {
    use crate::events::{BudgetKind, RunFailure};

    let mcp_fail = RunFailure::McpServerFailed {
        server: "docs".to_owned(),
        reason: "exit 1".to_owned(),
    };
    let sf = || TapeLine::StartupFailed {
        failure: mcp_fail.clone(),
    };
    let interrupted = TapeLine::Interrupted {
        stage: InterruptStage::DuringScript,
        run_started: true,
        queued: Vec::new(),
    };
    let wc = TapeLine::BudgetBreached {
        kind: BudgetKind::WallClock,
    };
    let wrong_kind = TapeLine::StartupFailed {
        failure: RunFailure::BudgetExceeded {
            budget_kind: BudgetKind::Tokens,
        },
    };
    let forbidden =
        "a startup failure recording cannot contain calls, interruptions, or budget breaches";
    let before_only = "a startup failure recording may only contain before-phase run events";
    let drain_event = || phase_run_event(TapePhase::Drain, Some(0));
    let after_event = || phase_run_event(TapePhase::After, None);
    assert_header_rejections(vec![
        (vec![sf(), sf()], "a second startup failure marker follows"),
        (vec![sample_call_line(), sf()], forbidden),
        (vec![sf(), sample_call_line()], forbidden),
        (vec![interrupted, sf()], forbidden),
        (vec![wc, sf()], forbidden),
        (
            vec![wrong_kind],
            "startup failure marker must record an mcp_server_failed error",
        ),
        (vec![drain_event(), sf()], before_only),
        (vec![sf(), drain_event()], before_only),
        (vec![after_event(), sf()], before_only),
        (vec![sf(), after_event()], before_only),
    ]);
}

fn assert_budget_breached_loads() {
    use crate::events::BudgetKind;

    let dir = tempfile::tempdir().unwrap();
    let valid = write_tape_lines(
        dir.path(),
        &[
            TapeLine::Header(header_with_refusal(None)),
            sample_call_line(),
            TapeLine::BudgetBreached {
                kind: BudgetKind::WallClock,
            },
        ],
        None,
    );
    let strict = ReplayTape::load(&valid, OnMiss::Fail).expect("valid budget breach");
    assert_eq!(strict.budget_breach(), Some(BudgetKind::WallClock));
    let resume = ReplayTape::load(&valid, OnMiss::GoLive).expect("resume ignores breach");
    assert!(resume.budget_breach().is_none());
}

fn assert_budget_breached_rejections() {
    use crate::events::{BudgetKind, RunFailure};

    let wc = || TapeLine::BudgetBreached {
        kind: BudgetKind::WallClock,
    };
    let interrupted = || TapeLine::Interrupted {
        stage: InterruptStage::DuringScript,
        run_started: true,
        queued: Vec::new(),
    };
    let startup_failed = TapeLine::StartupFailed {
        failure: RunFailure::McpServerFailed {
            server: "docs".to_owned(),
            reason: "boom".to_owned(),
        },
    };
    let combined = "recording cannot combine budget breach with interruption or startup failure";
    assert_header_rejections(vec![
        (vec![wc(), wc()], "a second budget breach marker follows"),
        (
            vec![TapeLine::BudgetBreached {
                kind: BudgetKind::Tokens,
            }],
            "recording budget breach marker must be wall_clock",
        ),
        (vec![interrupted(), wc()], combined),
        (vec![wc(), interrupted()], combined),
        (vec![startup_failed, wc()], combined),
    ]);
}

#[test]
fn tape_header_refused_corrupt_body_startup_failed_and_budget_breached_validation() {
    assert_refused_header_loads_and_rejects_empty();
    assert_refused_header_rejects_trailing_data();
    assert_corrupt_body_hides_canary();
    assert_startup_failed_loads();
    assert_startup_failed_rejections();
    assert_budget_breached_loads();
    assert_budget_breached_rejections();
}
