//! Resuming and replaying a run that broke its budget.

use super::*;

fn record_two_sibling_token_breach(tape: &Path, responses: &Path, start: &Value) {
    let call_b = json!({"type": "call", "id": 2, "kind": "agent", "name": "b", "payload": {"prompt": "first"}});
    let call_a = json!({"type": "call", "id": 1, "kind": "agent", "name": "a", "payload": {"prompt": "second"}});
    let gate = std::net::TcpListener::bind("127.0.0.1:0").expect("bind gate");
    let port = gate.local_addr().unwrap().port();
    let mut cmd = scripted_sdk_cmd(
        &["--host", "python", "--record", tape.to_str().unwrap()],
        responses,
    );
    cmd.env("ORNO_TEST_SDK_REPLY_GATE", port.to_string());
    let (mut live, _) = SdkWorker::open_session(cmd, start);
    live.send(&call_b);
    let mut live_frames = Vec::new();
    read_until_node_started(&live, "b#1", &mut live_frames);
    let _held = accept_bounded(&gate, FRAME_WAIT);
    live.send(&call_a);
    live_frames.extend(live.drain_all());
    assert_eq!(live.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert!(live_frames.iter().all(|f| f["type"] != "reply"));
    let lines = read_tape_lines(tape);
    let breaching = lines
        .iter()
        .find(|l| l["type"] == "call" && l["node_id"] == "a#1")
        .expect("a#1 tape call line");
    assert_eq!(
        breaching["result"],
        json!({"budget_exceeded": {"budget_kind": "tokens"}}),
        "{breaching}"
    );
    assert_eq!(breaching["usage"]["total_tokens"], 20, "{breaching}");
    let sibling = lines
        .iter()
        .find(|l| l["type"] == "call" && l["node_id"] == "b#1")
        .expect("b#1 tape call line");
    assert_eq!(sibling["result"], "unsettled", "{sibling}");
    assert_eq!(sibling["usage"]["total_tokens"], 7, "{sibling}");
}

fn check_two_sibling_token_breach(dir: &Path, plan: &Value) {
    let tape = dir.join("breach2.ndjson");
    let responses = write_scripted_responses(
        dir,
        "breach2_resp.json",
        &json!([
            {"content": "from b", "finish_reason": "stop", "usage": {"input_tokens": 3, "output_tokens": 4, "total_tokens": 7}},
            {"content": "from a", "finish_reason": "stop", "usage": {"input_tokens": 15, "output_tokens": 5, "total_tokens": 20}},
        ]),
    );
    let mut start = start_msg(plan, json!({}), json!({}));
    start["max_parallel"] = json!(2);
    record_two_sibling_token_breach(&tape, &responses, &start);

    let call_b = json!({"type": "call", "id": 2, "kind": "agent", "name": "b", "payload": {"prompt": "first"}});
    let call_a = json!({"type": "call", "id": 1, "kind": "agent", "name": "a", "payload": {"prompt": "second"}});
    let (mut replay, _) = SdkWorker::open_session(
        sdk_cmd(&["--host", "python", "--replay", tape.to_str().unwrap()]),
        &start,
    );
    replay.send(&call_b);
    let mut rep_frames = Vec::new();
    read_until_node_started(&replay, "b#1", &mut rep_frames);
    replay.send(&call_a);
    rep_frames.extend(replay.drain_all());
    assert_eq!(replay.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert!(rep_frames.iter().all(|f| f["type"] != "reply"));
    let rep_fin = find_run_finished(&rep_frames);
    assert_eq!(
        rep_fin["error"],
        json!({"kind": "budget_exceeded", "budget_kind": "tokens"})
    );
    assert_eq!(rep_fin["usage"]["total_tokens"], 27);
}

fn record_seed_and_resume_breach(dir: &Path, plan: &Value, log: &Path) -> PathBuf {
    let seed_path = dir.join("seed_breach.ndjson");
    let combined = dir.join("combined_breach.ndjson");
    let responses = write_scripted_responses(
        dir,
        "resume_breach_resp.json",
        &json!([
            {"content": "over", "finish_reason": "stop", "usage": {"input_tokens": 15, "output_tokens": 5, "total_tokens": 20}},
        ]),
    );
    let start = start_msg(plan, json!({}), json!({}));
    let seed_bytes = record_single_spy_seed(&seed_path, &start);

    clear_spy_log(log);
    let helper_call = json!({"type": "call", "id": 3, "kind": "agent", "name": "helper", "payload": {"prompt": "over"}});
    let cmd = scripted_sdk_cmd(
        &[
            "--host",
            "python",
            "--resume",
            seed_path.to_str().unwrap(),
            "--record",
            combined.to_str().unwrap(),
        ],
        &responses,
    );
    let (mut resumed, _) = SdkWorker::open_session(cmd, &start);
    resumed.send(&cmd_call(1, "spy", "one"));
    let mut resumed_seen = Vec::new();
    assert_eq!(
        read_until_type(&resumed, "reply", &mut resumed_seen)["value"]["stdout"],
        "one\n"
    );
    resumed.send(&helper_call);
    let resumed_rest = resumed.drain_all();
    assert_eq!(resumed.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert_eq!(std::fs::read(&seed_path).unwrap(), seed_bytes);
    assert!(read_spy_log(log).is_empty());
    assert_eq!(
        find_run_finished(&resumed_rest)["error"],
        json!({"kind": "budget_exceeded", "budget_kind": "tokens"})
    );
    combined
}

fn check_resume_miss_to_token_breach(dir: &Path, plan: &Value, log: &Path) {
    let combined = record_seed_and_resume_breach(dir, plan, log);
    let lines = read_tape_lines(&combined);
    let calls: Vec<_> = lines.iter().filter(|l| l["type"] == "call").collect();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0]["order"], json!([0, 1]));
    assert_eq!(calls[1]["order"][0], json!(2));

    clear_spy_log(log);
    let start = start_msg(plan, json!({}), json!({}));
    let helper_call = json!({"type": "call", "id": 3, "kind": "agent", "name": "helper", "payload": {"prompt": "over"}});
    let (mut replayed, _) = SdkWorker::open_session(
        sdk_cmd(&["--host", "python", "--replay", combined.to_str().unwrap()]),
        &start,
    );
    replayed.send(&cmd_call(1, "spy", "one"));
    let mut replayed_seen = Vec::new();
    assert_eq!(
        read_until_type(&replayed, "reply", &mut replayed_seen)["value"]["stdout"],
        "one\n"
    );
    replayed.send(&helper_call);
    let replayed_rest = replayed.drain_all();
    assert_eq!(replayed.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert!(replayed_rest.iter().all(|f| f["type"] != "reply"));
    let replayed_fin = find_run_finished(&replayed_rest);
    assert_eq!(
        replayed_fin["error"],
        json!({"kind": "budget_exceeded", "budget_kind": "tokens"})
    );
    assert_eq!(replayed_fin["usage"]["total_tokens"], 20);
    assert!(read_spy_log(log).is_empty());
}

#[test]
fn abandoned_budget_breach_two_siblings_and_resume_miss_to_token_breach_replay_offline() {
    let dir = TempDir::new().expect("tempdir");
    let (script, log) = write_spy_cmd(dir.path());
    let plan = json!({
        "budget": {"max_agent_calls": 4, "max_cmd_calls": 2, "max_total_tokens": 10, "timeout_secs": 30},
        "commands": {"spy": {"argv": ["python3", script, log]}},
        "agents": {
            "a": base_agent_cfg(json!([])),
            "b": base_agent_cfg(json!([])),
            "helper": base_agent_cfg(json!([])),
        },
    });
    check_two_sibling_token_breach(dir.path(), &plan);
    check_resume_miss_to_token_breach(dir.path(), &plan, &log);
}
