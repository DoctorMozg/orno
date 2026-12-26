//! The external recorder: headers, faults and out-of-order calls.

use super::*;
use crate::events::ORNO_VERSION;

fn recorded_cmd(node_id: &str, value: Value) -> RecordedCall {
    RecordedCall {
        node_id: node_id.to_owned(),
        metadata: CallMetadata::default(),
        request_hash: format!("hash-{node_id}"),
        failure: None,
        result: CallResult::Resolved(value),
        usage: CallUsage::default(),
    }
}

fn run_started_event() -> Event {
    Event::RunStarted {
        run_id: ADMISSION_RUN.to_owned(),
        orno_version: ORNO_VERSION.to_owned(),
    }
}

fn cmd_event(node_id: &str, finished: bool) -> Event {
    if finished {
        Event::NodeFinished {
            run_id: ADMISSION_RUN.to_owned(),
            node_id: node_id.to_owned(),
            node_kind: "cmd".to_owned(),
            metadata: CallMetadata::default(),
            ok: true,
            failure: None,
        }
    } else {
        Event::NodeStarted {
            run_id: ADMISSION_RUN.to_owned(),
            node_id: node_id.to_owned(),
            node_kind: "cmd".to_owned(),
            metadata: CallMetadata::default(),
        }
    }
}

fn probe_starting_event() -> Event {
    Event::McpServerStarting {
        run_id: ADMISSION_RUN.to_owned(),
        server: "probe".to_owned(),
        transport: "stdio".to_owned(),
    }
}

#[tokio::test]
async fn empty_refusal_is_rejected_before_open() {
    let dir = tmp();
    let open_count = Arc::new(AtomicUsize::new(0));
    let path = dir.path().join("empty-refusal.ndjson");
    let empty = PreStartRefusal {
        kind: RefusalKind::PreflightFailed,
        message: String::new(),
    };
    let err = TapeRecorder::write_refused_header_with_hooks(
        &path,
        ext_header(Some(empty)),
        TapeIoHooks {
            before_open: Some(Arc::new({
                let open_count = open_count.clone();
                move || {
                    open_count.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
            })),
            ..TapeIoHooks::default()
        },
    )
    .await
    .expect_err("empty refusal rejected before open");
    assert!(matches!(err, TapeError::Header { .. }), "{err:?}");
    assert_eq!(open_count.load(Ordering::SeqCst), 0);
    assert!(!path.exists());
}

fn missing_key_refusal() -> PreStartRefusal {
    PreStartRefusal {
        kind: RefusalKind::PreflightFailed,
        message: "missing key".to_owned(),
    }
}

#[rstest::rstest]
#[case::append(TapeIoHooks {
    before_append: Some(Arc::new(|| Err(std::io::Error::other("append fault")))),
    ..TapeIoHooks::default()
})]
#[case::sync(TapeIoHooks {
    before_sync: Some(Arc::new(|| Err(std::io::Error::other("sync fault")))),
    ..TapeIoHooks::default()
})]
#[tokio::test]
async fn refused_header_is_removed_after_a_write_failure(#[case] hooks: TapeIoHooks) {
    let dir = tmp();
    let path = dir.path().join("refused.ndjson");

    let err = TapeRecorder::write_refused_header_with_hooks(
        &path,
        ext_header(Some(missing_key_refusal())),
        hooks,
    )
    .await
    .expect_err("the write fault surfaces");

    assert!(matches!(err, TapeError::Io { .. }), "{err:?}");
    assert!(!path.exists());
}

#[tokio::test]
async fn refused_header_keeps_its_refusal() {
    let dir = tmp();
    let path = dir.path().join("refused.ndjson");

    TapeRecorder::write_refused_header(&path, ext_header(Some(missing_key_refusal())))
        .await
        .expect("valid refused header writes");

    let loaded = ReplayTape::load(&path, OnMiss::Fail).expect("refused tape loads");
    assert_eq!(loaded.header().refused, Some(missing_key_refusal()));
}

#[tokio::test]
async fn create_external_cleans_up_on_append_failure() {
    let dir = tmp();
    let p_ext = dir.path().join("ext-append.ndjson");
    let err = TapeRecorder::create_external_with_hooks(
        &p_ext,
        ext_header(None),
        TapeIoHooks {
            before_append: Some(Arc::new(|| Err(std::io::Error::other("append fault")))),
            ..TapeIoHooks::default()
        },
    )
    .await
    .expect_err("append fault fails creation");
    assert!(matches!(err, TapeError::Io { .. }), "{err:?}");
    assert!(!p_ext.exists(), "partial external tape must be removed");
}

#[tokio::test]
async fn external_calls_finished_out_of_order_flush_in_order() {
    let dir = tmp();
    let path = dir.path().join("ooo.ndjson");
    let rec = TapeRecorder::create_external(&path, ext_header(None))
        .await
        .unwrap();
    rec.capture_event(&run_started_event());
    rec.capture_event(&cmd_event("cmd#1", false));
    rec.capture_event(&cmd_event("cmd#2", false));
    rec.capture_event(&cmd_event("cmd#1", true));
    rec.capture_event(&cmd_event("cmd#2", true));
    rec.record_settled_call(recorded_cmd("cmd#2", json!(2)));
    rec.record_settled_call(recorded_cmd("cmd#1", json!(1)));
    rec.record_terminal(TerminalRecord {
        interruption: None,
        queued: Vec::new(),
        budget_breach: None,
    });
    rec.finish().await.unwrap();

    let rows = entries(&path);
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[1]["node_id"], "cmd#1");
    assert_eq!(rows[1]["order"], json!([0, 2]));
    assert_eq!(rows[2]["node_id"], "cmd#2");
    assert_eq!(rows[2]["order"], json!([1, 3]));
    ReplayTape::load(&path, OnMiss::Fail).expect("ordered external tape loads");
}

#[tokio::test]
async fn external_omitted_head_halts_calls_drain_and_terminal() {
    let dir = tmp();
    let path = dir.path().join("omitted-head.ndjson");
    let rec = TapeRecorder::create_external(&path, ext_header(None))
        .await
        .unwrap();
    rec.capture_event(&run_started_event());
    rec.capture_event(&cmd_event("cmd#1", false));
    rec.capture_event(&cmd_event("cmd#2", false));
    rec.capture_event(&cmd_event("cmd#1", true));
    rec.capture_event(&cmd_event("cmd#2", true));
    rec.capture_event(&probe_starting_event());
    rec.record_settled_call(recorded_cmd("cmd#2", json!(2)));
    rec.record_terminal(TerminalRecord {
        interruption: Some(InterruptStage::DuringScript),
        queued: Vec::new(),
        budget_breach: None,
    });
    rec.finish().await.unwrap();

    let rows = entries(&path);
    assert_eq!(
        rows.len(),
        1,
        "head omission halts calls, drain, terminal: {rows:?}"
    );
}

#[tokio::test]
async fn external_flushed_child_with_unclosed_head_fails_with_gap_zero() {
    let dir = tmp();
    let path = dir.path().join("gap-zero.ndjson");
    let rec = TapeRecorder::create_external(&path, ext_header(None))
        .await
        .unwrap();
    rec.capture_event(&run_started_event());
    rec.capture_event(&cmd_event("cmd#1", false));
    rec.capture_event(&cmd_event("cmd#2", false));
    rec.capture_event(&cmd_event("cmd#2", true));
    rec.record_settled_call(recorded_cmd("cmd#2", json!(2)));
    rec.record_terminal(TerminalRecord {
        interruption: None,
        queued: Vec::new(),
        budget_breach: None,
    });
    rec.finish().await.unwrap();

    let err = ReplayTape::load(&path, OnMiss::Fail).expect_err("gap at pos 0 fails closed");
    assert!(
        matches!(
            err,
            TapeError::Timeline {
                fault: TimelineFault::Gap { position: 0 },
                ..
            }
        ),
        "{err:?}"
    );
}

#[tokio::test]
async fn external_buffered_drain_flushes_once_when_head_completes() {
    let dir = tmp();
    let path = dir.path().join("buffered-drain.ndjson");
    let rec = TapeRecorder::create_external(&path, ext_header(None))
        .await
        .unwrap();
    rec.capture_event(&run_started_event());
    rec.capture_event(&cmd_event("cmd#1", false));
    rec.capture_event(&cmd_event("cmd#2", false));
    rec.capture_event(&cmd_event("cmd#1", true));
    rec.capture_event(&cmd_event("cmd#2", true));
    rec.record_settled_call(recorded_cmd("cmd#2", json!(2)));
    rec.capture_event(&probe_starting_event());
    rec.record_settled_call(recorded_cmd("cmd#1", json!(1)));
    // Duplicate settlement for an already-recorded node must be ignored.
    rec.record_settled_call(recorded_cmd("cmd#1", json!(99)));
    rec.record_terminal(TerminalRecord {
        interruption: None,
        queued: Vec::new(),
        budget_breach: None,
    });
    rec.finish().await.unwrap();

    let rows = entries(&path);
    assert_eq!(rows.len(), 4, "{rows:?}");
    assert_eq!(rows[1]["node_id"], "cmd#1");
    assert_eq!(rows[2]["node_id"], "cmd#2");
    assert_eq!(rows[3]["type"], "run_event");
    assert_eq!(rows[3]["position"], 4);
    ReplayTape::load(&path, OnMiss::Fail).expect("flushed drain tape loads");
}
