//! Recording a run that is interrupted.

use super::*;

fn record_host_cancel_tape(tape: &Path, start: &Value) {
    let gate = std::net::TcpListener::bind("127.0.0.1:0").expect("bind gate");
    let port = gate.local_addr().unwrap().port();
    let mut cmd = sdk_cmd(&["--host", "python", "--record", tape.to_str().unwrap()]);
    cmd.env("ORNO_TEST_SDK_REPLY_GATE", port.to_string());
    let (mut live, _) = SdkWorker::open_session(cmd, start);
    live.send(&cmd_call(1, "spy", "one"));
    live.send(&cmd_call(2, "spy", "two"));
    let mut collected = Vec::new();
    let first = read_until_type(&live, "reply", &mut collected);
    assert_eq!(
        (&first["id"], &first["value"]["stdout"]),
        (&json!(1), &json!("one\n"))
    );
    let _held = accept_bounded(&gate, FRAME_WAIT);
    live.close_stdin();
    let live_rest = live.drain_all();
    assert_eq!(live.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert_eq!(
        live_rest.last().unwrap(),
        &json!({"type": "finished", "ok": false, "error": "run was interrupted"})
    );
    let lines = read_tape_lines(tape);
    assert!(
        lines
            .iter()
            .any(|l| l["node_id"] == "spy#1" && l["result"]["resolved"].is_object())
    );
    assert!(
        lines
            .iter()
            .any(|l| l["node_id"] == "spy#2" && l["result"] == "unsettled")
    );
    assert!(lines.iter().any(|l| l["type"] == "interrupted"
        && l["stage"] == "during_script"
        && l["run_started"] == true));
}

#[test]
fn host_cancel_records_interruption_and_replay_delivers_last_settled_reply_once() {
    let dir = TempDir::new().expect("tempdir");
    let (script, log) = write_spy_cmd(dir.path());
    let tape = dir.path().join("host_cancel.ndjson");
    let plan = spy_plan(&script, &log, 2, 30);
    let mut start = start_msg(&plan, json!({}), json!({}));
    start["max_parallel"] = json!(2);
    record_host_cancel_tape(&tape, &start);

    clear_spy_log(&log);
    let cmd = sdk_cmd(&["--host", "python", "--replay", tape.to_str().unwrap()]);
    let (mut replay, _) = SdkWorker::open_session(cmd, &start);
    let (_hold_tx, hold_rx) = mpsc::channel();
    let _feeder = spawn_stdin_feeder(
        replay.take_stdin(),
        vec![cmd_call(1, "spy", "one"), cmd_call(2, "spy", "two")],
        hold_rx,
    );
    let rep_frames = replay.drain_all();
    assert_eq!(replay.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    let replies: Vec<_> = rep_frames
        .iter()
        .enumerate()
        .filter(|(_, f)| f["type"] == "reply")
        .collect();
    assert_eq!(replies.len(), 1, "{rep_frames:?}");
    assert_eq!(
        (&replies[0].1["id"], &replies[0].1["value"]["stdout"]),
        (&json!(1), &json!("one\n"))
    );
    let run_fin_pos = rep_frames
        .iter()
        .position(|f| f["type"] == "event" && f["event"]["event"]["type"] == "run_finished")
        .unwrap();
    assert!(replies[0].0 < run_fin_pos);
    assert_eq!(
        rep_frames.last().unwrap(),
        &json!({"type": "finished", "ok": false, "error": "run was interrupted"})
    );
    assert!(read_spy_log(&log).is_empty());
}
