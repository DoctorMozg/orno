//! Resuming a run and replaying the combined tape.

use super::*;

struct ResumeFixture {
    seed_path: PathBuf,
    seed_bytes: Vec<u8>,
    header: Value,
    plan: Value,
    log: PathBuf,
}

fn record_resume_seed(dir: &Path, script: &Path, log: &Path) -> ResumeFixture {
    let seed_path = dir.join("seed.ndjson");
    let plan = json!({
        "workflow": "resume-demo",
        "budget": {"max_agent_calls": 1, "max_cmd_calls": 4, "timeout_secs": 30},
        "commands": {"spy": {"argv": ["python3", script, log]}},
    });
    let cmd = sdk_cmd(&["--host", "python", "--record", seed_path.to_str().unwrap()]);
    let (mut worker, _) = SdkWorker::open_session(cmd, &start_msg(&plan, json!({}), json!({})));
    let mut collected = Vec::new();
    for (id, arg) in [(1, "one"), (2, "two"), (3, "three")] {
        worker.send(&cmd_call(id, "spy", arg));
        assert_eq!(
            read_until_type(&worker, "reply", &mut collected)["value"]["stdout"],
            format!("{arg}\n")
        );
    }
    worker.send(&json!({"type": "finish", "output": "seed"}));
    drop(worker.drain_all());
    assert!(worker.wait_exit(CLEANUP_WAIT).0.success());
    let seed_bytes = std::fs::read(&seed_path).unwrap();
    let header = read_tape_lines(&seed_path)[0].clone();
    ResumeFixture {
        seed_path,
        seed_bytes,
        header,
        plan,
        log: log.to_path_buf(),
    }
}

fn replay_three_calls_offline(tape: &Path, fx: &ResumeFixture) {
    clear_spy_log(&fx.log);
    let cmd = sdk_cmd(&["--host", "python", "--replay", tape.to_str().unwrap()]);
    let (mut replay, ready) =
        SdkWorker::open_session(cmd, &start_msg(&fx.plan, json!({}), json!({})));
    assert_eq!(ready["run_id"], fx.header["run_id"]);
    let mut collected = Vec::new();
    for (id, arg) in [(1, "one"), (2, "two-edited"), (3, "three")] {
        replay.send(&cmd_call(id, "spy", arg));
        assert_eq!(
            read_until_type(&replay, "reply", &mut collected)["value"]["stdout"],
            format!("{arg}\n")
        );
    }
    replay.send(&json!({"type": "finish", "output": "combined"}));
    drop(replay.drain_all());
    assert!(replay.wait_exit(CLEANUP_WAIT).0.success());
    assert!(read_spy_log(&fx.log).is_empty());
}

fn check_resume_live_suffix(dir: &Path, fx: &ResumeFixture) {
    let combined = dir.join("combined.ndjson");
    clear_spy_log(&fx.log);
    let cmd = sdk_cmd(&[
        "--host",
        "python",
        "--resume",
        fx.seed_path.to_str().unwrap(),
        "--record",
        combined.to_str().unwrap(),
    ]);
    let (mut worker, _) = SdkWorker::open_session(cmd, &start_msg(&fx.plan, json!({}), json!({})));
    let mut collected = Vec::new();
    let mut stdouts = Vec::new();
    for (id, arg) in [(1, "one"), (2, "two-edited"), (3, "three")] {
        worker.send(&cmd_call(id, "spy", arg));
        let reply = read_until_type(&worker, "reply", &mut collected);
        stdouts.push(reply["value"]["stdout"].as_str().unwrap().to_owned());
    }
    worker.send(&json!({"type": "finish", "output": "combined"}));
    drop(worker.drain_all());
    assert!(worker.wait_exit(CLEANUP_WAIT).0.success());
    assert_eq!(stdouts, vec!["one\n", "two-edited\n", "three\n"]);
    assert_eq!(read_spy_log(&fx.log), vec!["two-edited", "three"]);
    assert_eq!(std::fs::read(&fx.seed_path).unwrap(), fx.seed_bytes);

    let lines = read_tape_lines(&combined);
    assert_eq!(
        (&lines[0]["host"], &lines[0]["workflow"]),
        (&json!("python"), &json!("resume-demo"))
    );
    assert_eq!(
        (&lines[0]["run_id"], &lines[0]["clock_ms"]),
        (&fx.header["run_id"], &fx.header["clock_ms"])
    );
    assert!(lines[0].get("refused").is_none());
    let orders: Vec<_> = lines
        .iter()
        .filter(|l| l["type"] == "call")
        .map(|l| &l["order"])
        .collect();
    assert_eq!(orders, vec![&json!([0, 1]), &json!([2, 3]), &json!([4, 5])]);
    replay_three_calls_offline(&combined, fx);
}

#[cfg(all(unix, feature = "test-transport"))]
fn replay_resume_eof_offline(tape: &Path, fx: &ResumeFixture) {
    clear_spy_log(&fx.log);
    let cmd = sdk_cmd(&["--host", "python", "--replay", tape.to_str().unwrap()]);
    let (mut replay, _) = SdkWorker::open_session(cmd, &start_msg(&fx.plan, json!({}), json!({})));
    let mut collected = Vec::new();
    replay.send(&cmd_call(1, "spy", "one"));
    assert_eq!(read_until_type(&replay, "reply", &mut collected)["id"], 1);
    replay.send(&cmd_call(3, "spy", "two-edited"));
    assert_eq!(read_until_type(&replay, "reply", &mut collected)["id"], 3);
    replay.send(&cmd_call(2, "spy", "three"));
    let rep_rest = replay.drain_all();
    assert_eq!(replay.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert!(rep_rest.iter().all(|f| f["type"] != "reply"));
    assert_eq!(
        rep_rest.last().unwrap(),
        &json!({"type": "finished", "ok": false, "error": "run was interrupted"})
    );
    assert!(read_spy_log(&fx.log).is_empty());
}

#[cfg(all(unix, feature = "test-transport"))]
fn check_resume_eof_interruption(dir: &Path, fx: &ResumeFixture) {
    let combined = dir.join("combined_eof.ndjson");
    clear_spy_log(&fx.log);
    let gate = std::net::TcpListener::bind("127.0.0.1:0").expect("bind gate");
    let port = gate.local_addr().unwrap().port();
    let mut cmd = sdk_cmd(&[
        "--host",
        "python",
        "--resume",
        fx.seed_path.to_str().unwrap(),
        "--record",
        combined.to_str().unwrap(),
    ]);
    cmd.env("ORNO_TEST_SDK_REPLY_GATE", port.to_string());
    let (mut worker, _) = SdkWorker::open_session(cmd, &start_msg(&fx.plan, json!({}), json!({})));
    let mut collected = Vec::new();
    worker.send(&cmd_call(1, "spy", "one"));
    assert_eq!(
        read_until_type(&worker, "reply", &mut collected)["value"]["stdout"],
        "one\n"
    );
    worker.send(&cmd_call(3, "spy", "two-edited"));
    assert_eq!(
        read_until_type(&worker, "reply", &mut collected)["value"]["stdout"],
        "two-edited\n"
    );
    worker.send(&cmd_call(2, "spy", "three"));
    let _held = accept_bounded(&gate, FRAME_WAIT);
    worker.close_stdin();
    let rest = worker.drain_all();
    assert_eq!(worker.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert_eq!(
        rest.last().unwrap(),
        &json!({"type": "finished", "ok": false, "error": "run was interrupted"})
    );
    assert_eq!(std::fs::read(&fx.seed_path).unwrap(), fx.seed_bytes);

    let lines = read_tape_lines(&combined);
    let calls: Vec<_> = lines.iter().filter(|l| l["type"] == "call").collect();
    assert_eq!(
        calls.iter().map(|c| &c["order"]).collect::<Vec<_>>(),
        vec![&json!([0, 1]), &json!([2, 3]), &json!([4, 5])]
    );
    assert_eq!(calls[2]["result"], "unsettled");
    assert!(lines.iter().any(|l| l["type"] == "interrupted"
        && l["stage"] == "during_script"
        && l["run_started"] == true));
    replay_resume_eof_offline(&combined, fx);
}

#[test]
fn sdk_resume_live_suffix_combined_tape_replays_offline() {
    let dir = TempDir::new().expect("tempdir");
    let (script, log) = write_spy_cmd(dir.path());
    let fx = record_resume_seed(dir.path(), &script, &log);
    check_resume_live_suffix(dir.path(), &fx);
}

#[cfg(all(unix, feature = "test-transport"))]
#[test]
fn sdk_resume_eof_interruption_combined_tape_replays_offline() {
    let dir = TempDir::new().expect("tempdir");
    let (script, log) = write_spy_cmd(dir.path());
    let fx = record_resume_seed(dir.path(), &script, &log);
    check_resume_eof_interruption(dir.path(), &fx);
}
