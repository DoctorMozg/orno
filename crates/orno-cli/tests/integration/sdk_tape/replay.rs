//! Recording a run and replaying it.

use super::*;

fn assert_run_parity(recorded: &[Value], replayed: &[Value], expected_env: &Value) {
    let recorded_types: Vec<_> = recorded.iter().map(|f| &f["type"]).collect();
    let replayed_types: Vec<_> = replayed.iter().map(|f| &f["type"]).collect();
    assert_eq!(recorded_types, replayed_types, "frame sequence mismatch");

    let (recorded_ready, replayed_ready) = (&recorded[0], &replayed[0]);
    assert_eq!(recorded_ready["run_id"], replayed_ready["run_id"]);
    assert_eq!(recorded_ready["protocol"], replayed_ready["protocol"]);
    assert_eq!(
        recorded_ready["capabilities"],
        replayed_ready["capabilities"]
    );
    assert!(recorded_ready.get("env").is_none());
    assert_eq!(&replayed_ready["env"], expected_env);

    assert_eq!(event_payloads(recorded), event_payloads(replayed));
    let recorded_replies: Vec<_> = recorded.iter().filter(|f| f["type"] == "reply").collect();
    let replayed_replies: Vec<_> = replayed.iter().filter(|f| f["type"] == "reply").collect();
    assert_eq!(recorded_replies, replayed_replies);
    assert_eq!(recorded.last(), replayed.last());
}

fn cross_host_plan(script: &Path, log: &Path) -> Value {
    json!({
        "workflow": "cross-host-demo",
        "budget": {"max_agent_calls": 1, "max_cmd_calls": 2, "timeout_secs": 30},
        "agents": {"unused": {
            "model": "m", "provider": "openai",
            "base_url": "https://api.example.invalid/v1",
            "headers": {"Authorization": {"$secret": "API_KEY"}},
            "policy": {"max_iterations": 1, "max_total_tokens": 1000, "max_tool_calls": 0,
                       "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false,
                       "max_parse_retries": 0},
        }},
        "commands": {"spy": {"argv": ["python3", script, log]}},
    })
}

fn run_two_spy_calls(args: &[&str], plan: &Value, secrets: Value, send_cancel: bool) -> Vec<Value> {
    let start = start_msg(plan, json!({"TARGET": "alpha"}), secrets);
    let (mut worker, ready) = SdkWorker::open_session(sdk_cmd(args), &start);
    let mut frames = vec![ready, json!({"type": "started"})];
    worker.send(&cmd_call(1, "spy", "mask:one"));
    if send_cancel {
        worker.send(&json!({"type": "cancel", "id": 1}));
    }
    assert_eq!(
        read_until_type(&worker, "reply", &mut frames)["value"]["stdout"],
        "one token=***\n"
    );
    worker.send(&cmd_call(2, "spy", "mask:two"));
    assert_eq!(
        read_until_type(&worker, "reply", &mut frames)["value"]["stdout"],
        "two token=***\n"
    );
    worker.send(&json!({"type": "finish", "output": "got ***"}));
    frames.extend(worker.drain_all());
    assert!(worker.wait_exit(CLEANUP_WAIT).0.success());
    frames
}

fn check_replay_misses(tape: &Path, plan: &Value) {
    let tape_s = tape.to_str().unwrap();
    let start = start_msg(plan, json!({"TARGET": "alpha"}), json!({}));
    for early_finish in [false, true] {
        let (mut worker, _) =
            SdkWorker::open_session(sdk_cmd(&["--host", "python", "--replay", tape_s]), &start);
        if early_finish {
            let mut collected = Vec::new();
            worker.send(&cmd_call(1, "spy", "mask:one"));
            read_until_type(&worker, "reply", &mut collected);
            worker.send(&json!({"type": "finish", "output": "early"}));
        } else {
            worker.send(&cmd_call(1, "spy", "mask:altered"));
        }
        let rest = worker.drain_all();
        assert_eq!(worker.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
        assert_eq!(find_run_finished(&rest)["error"]["kind"], "replay_miss");
    }
}

fn check_cli_cross_host_replay(dir: &Path, tape: &Path, script: &Path, log: &Path) {
    let js_path = dir.join("pipeline.js");
    let js = format!(
        r#"
import {{ secret }} from "orno";
export const env = ["TARGET"];
export const secrets = ["API_KEY"];
export function plan(ctx) {{
  if (ctx.env.TARGET !== "alpha") throw new Error("env mismatch");
  return {{
    workflow: "cross-host-demo",
    budget: {{ max_agent_calls: 1, max_cmd_calls: 2, timeout_secs: 30 }},
    agents: {{ unused: {{
      model: "m", provider: "openai", base_url: "https://api.example.invalid/v1",
      headers: {{ Authorization: secret("API_KEY") }},
      policy: {{ max_iterations: 1, max_total_tokens: 1000, max_tool_calls: 0,
        max_subagent_depth: 0, allow_mutations: false, allow_network: false, max_parse_retries: 0 }},
    }} }},
    commands: {{ spy: {{ argv: ["python3", {spy}, {log}] }} }},
  }};
}}
export async function run(ctx) {{
  const a = await ctx.cmd.spy(["mask:one"]);
  const b = await ctx.cmd.spy(["mask:two"]);
  if (a.stdout !== "one token=***\n" || b.stdout !== "two token=***\n") throw new Error("bad stdout");
  return "got ***";
}}
"#,
        spy = serde_json::to_string(script.to_str().unwrap()).unwrap(),
        log = serde_json::to_string(log.to_str().unwrap()).unwrap(),
    );
    std::fs::write(&js_path, js).expect("write cross-host pipeline.js");
    clear_spy_log(log);
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_orno"));
    cmd.args([
        "replay",
        tape.to_str().unwrap(),
        "--script",
        js_path.to_str().unwrap(),
    ])
    .env_remove("API_KEY");
    let (status, stdout, stderr) = run_command_bounded(cmd, FRAME_WAIT);
    assert!(status.success(), "stderr={stderr}");
    assert!(read_spy_log(log).is_empty());
    let last: Value = serde_json::from_str(stdout.lines().last().unwrap()).unwrap();
    assert_eq!(last["event"]["type"], "run_finished");
    assert_eq!(last["event"]["ok"], true);
    assert_eq!(last["event"]["output"], "got ***");
}

#[test]
fn sdk_command_record_strict_replay_env_binding_and_cli_cross_host() {
    let dir = TempDir::new().expect("tempdir");
    let (script, log) = write_spy_cmd(dir.path());
    let tape = dir.path().join("cmd.ndjson");
    let plan = cross_host_plan(&script, &log);

    let recorded_frames = run_two_spy_calls(
        &["--host", "python", "--record", tape.to_str().unwrap()],
        &plan,
        json!({"API_KEY": "live-secret-token-99"}),
        false,
    );
    assert_eq!(read_spy_log(&log), vec!["mask:one", "mask:two"]);

    clear_spy_log(&log);
    let replayed_frames = run_two_spy_calls(
        &["--host", "python", "--replay", tape.to_str().unwrap()],
        &plan,
        json!({}),
        true,
    );
    assert!(read_spy_log(&log).is_empty());
    assert_run_parity(
        &recorded_frames,
        &replayed_frames,
        &json!({"TARGET": "alpha"}),
    );
    check_replay_misses(&tape, &plan);
    check_cli_cross_host_replay(dir.path(), &tape, &script, &log);
}

#[cfg(unix)]
fn record_wall_clock_tape(tape: &Path, start: &Value) {
    let cmd = sdk_cmd(&["--host", "python", "--record", tape.to_str().unwrap()]);
    let (mut live, _) = SdkWorker::open_session(cmd, start);
    live.send(&cmd_call(1, "spy", "fast"));
    let mut live_seen = Vec::new();
    assert_eq!(
        read_until_type(&live, "reply", &mut live_seen)["value"]["stdout"],
        "fast\n"
    );
    live.send(&cmd_call(2, "spy", "sleep"));
    let live_rest = live.drain_all();
    assert_eq!(live.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert_eq!(
        find_run_finished(&live_rest)["error"],
        json!({"kind": "budget_exceeded", "budget_kind": "wall_clock"})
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
    assert!(
        lines
            .iter()
            .any(|l| l["type"] == "budget_breached" && l["kind"] == "wall_clock")
    );
}

#[cfg(unix)]
#[test]
fn sdk_wall_clock_timeout_records_budget_breached_and_replays_immediately() {
    let dir = TempDir::new().expect("tempdir");
    let (script, log) = write_spy_cmd(dir.path());
    let tape = dir.path().join("wall_clock.ndjson");
    let plan = spy_plan(&script, &log, 2, 3);
    let mut start = start_msg(&plan, json!({}), json!({}));
    start["max_parallel"] = json!(2);
    record_wall_clock_tape(&tape, &start);

    clear_spy_log(&log);
    let cmd = sdk_cmd(&["--host", "python", "--replay", tape.to_str().unwrap()]);
    let (mut replay, _) = SdkWorker::open_session(cmd, &start);
    replay.send(&cmd_call(1, "spy", "fast"));
    let mut collected = Vec::new();
    assert_eq!(read_until_type(&replay, "reply", &mut collected)["id"], 1);
    replay.send(&cmd_call(2, "spy", "sleep"));
    let began = Instant::now();
    let rep_rest = replay.drain_all();
    assert_eq!(replay.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert!(
        began.elapsed() < Duration::from_millis(1500),
        "elapsed={:?}",
        began.elapsed()
    );
    assert!(rep_rest.iter().all(|f| f["type"] != "reply"));
    assert_eq!(
        find_run_finished(&rep_rest)["error"],
        json!({"kind": "budget_exceeded", "budget_kind": "wall_clock"})
    );
    assert!(read_spy_log(&log).is_empty());
}

#[cfg(feature = "test-transport")]
fn record_scripted_agent_call(tape: &Path, responses: &Path, start: &Value, call: &Value) -> Value {
    let cmd = scripted_sdk_cmd(
        &["--host", "python", "--record", tape.to_str().unwrap()],
        responses,
    );
    let (mut live, _) = SdkWorker::open_session(cmd, start);
    live.send(call);
    let live_reply = loop {
        let frame = live.next_frame().expect("frame");
        match frame["type"].as_str().unwrap() {
            "hook" => live.send(&json!({"type": "hook_result", "id": frame["id"]})),
            "tool_call" => live.send(
                &json!({"type": "tool_result", "id": frame["id"], "ok": true, "content": "Ada"}),
            ),
            "reply" => break frame,
            _ => {},
        }
    };
    live.send(&json!({"type": "finish", "output": "ok"}));
    drop(live.drain_all());
    assert!(live.wait_exit(CLEANUP_WAIT).0.success());
    live_reply
}

#[cfg(feature = "test-transport")]
#[test]
fn sdk_agent_record_and_strict_replay_rendered_pii_zero_callbacks_hooks_deltas() {
    let dir = TempDir::new().expect("tempdir");
    let tape = dir.path().join("agent.ndjson");
    let responses = write_scripted_responses(
        dir.path(),
        "agent_resp.json",
        &json!([
            {"content": "calling", "finish_reason": "tool_calls",
             "tool_calls": [{"call_id": "c1", "fn_name": "callback_lookup", "fn_arguments": {"q": "ada"}}],
             "usage": {"input_tokens": 5, "output_tokens": 3, "total_tokens": 8}},
            {"content": "clean answer", "finish_reason": "stop",
             "usage": {"input_tokens": 4, "output_tokens": 2, "total_tokens": 6}},
        ]),
    );
    let plan = json!({
        "budget": {"max_agent_calls": 1, "timeout_secs": 30},
        "middleware": {"pii": {"recognizers": [{"id": "card", "kind": "regex", "pattern": r"\b\d{16}\b", "action": "redact"}]}},
        "agents": {"helper": base_agent_cfg(json!(["callback.lookup"]))},
        "callback_tools": {"lookup": {
            "description": "Lookup", "effect": "read_only",
            "input_schema": {"type": "object", "properties": {"q": {"type": "string"}}},
        }},
    });
    let mut start = start_msg(&plan, json!({}), json!({}));
    start["hooks"] = json!(["before_llm_call", "before_dispatch", "after_result"]);
    let call = json!({"type": "call", "id": 1, "kind": "agent", "name": "helper", "stream": true,
                      "payload": {"prompt": "Review card", "input": {"card": 4_111_111_111_111_111_u64}}});
    let live_reply = record_scripted_agent_call(&tape, &responses, &start, &call);

    let (mut replay, _) = SdkWorker::open_session(
        sdk_cmd(&["--host", "python", "--replay", tape.to_str().unwrap()]),
        &start,
    );
    replay.send(&call);
    let mut rep_frames = Vec::new();
    let rep_reply = read_until_type(&replay, "reply", &mut rep_frames);
    replay.send(&json!({"type": "finish", "output": "ok"}));
    rep_frames.extend(replay.drain_all());
    assert!(replay.wait_exit(CLEANUP_WAIT).0.success());
    assert_eq!(rep_reply["value"], live_reply["value"]);
    assert!(
        rep_frames
            .iter()
            .all(|f| !matches!(f["type"].as_str(), Some("hook" | "tool_call" | "delta")))
    );
    assert_eq!(find_run_finished(&rep_frames)["usage"]["total_tokens"], 14);
}

#[cfg(feature = "test-transport")]
fn assert_privacy_node_finished_clean(frames: &[Value]) {
    let events = event_payloads(frames);
    let node_fins: Vec<_> = events
        .iter()
        .filter(|e| e["type"] == "node_finished")
        .collect();
    assert_eq!(node_fins.len(), 2, "{node_fins:?}");
    assert_eq!(
        (&node_fins[0]["node_id"], &node_fins[0]["failure"]["kind"]),
        (&json!("helper#1"), &json!("privacy_blocked"))
    );
    assert_eq!(
        (&node_fins[1]["node_id"], &node_fins[1]["failure"]["kind"]),
        (&json!("sibling#1"), &json!("cancelled"))
    );
    for nf in &node_fins {
        let failure_json = nf["failure"].to_string();
        assert!(
            !failure_json.contains("41"),
            "node_finished failure leaked canary: {failure_json}"
        );
    }
}

#[cfg(feature = "test-transport")]
fn record_event_only_privacy_failure(
    tape: &Path,
    responses: &Path,
    plan: &Value,
    helper_call: &Value,
) -> String {
    let mut live_start = start_msg(plan, json!({}), json!({"CANARY": "41"}));
    live_start["max_parallel"] = json!(2);
    let cmd = scripted_sdk_cmd(
        &["--host", "python", "--record", tape.to_str().unwrap()],
        responses,
    );
    let (mut live, _) = SdkWorker::open_session(cmd, &live_start);
    live.send(&cmd_call(1, "sibling", "sleep"));
    let mut live_frames = Vec::new();
    read_until_node_started(&live, "sibling#1", &mut live_frames);
    live.send(helper_call);
    live_frames.extend(live.drain_all());
    assert_eq!(live.wait_exit(CLEANUP_WAIT).0.code(), Some(1));

    assert_privacy_node_finished_clean(&live_frames);
    let live_fin = find_run_finished(&live_frames);
    assert_eq!(live_fin["error"]["kind"], "internal");
    let live_msg = live_fin["error"]["message"].as_str().unwrap().to_owned();
    assert!(
        !live_msg.contains("JS engine error: ") && !live_msg.contains("41"),
        "{live_msg}"
    );

    let lines = read_tape_lines(tape);
    let helper_line = lines.iter().find(|l| l["node_id"] == "helper#1").unwrap();
    assert_eq!(
        helper_line["result"]["protocol_failure"]["message"],
        live_msg
    );
    assert!(!helper_line["failure"].to_string().contains("41"));
    assert_eq!(
        lines.iter().find(|l| l["node_id"] == "sibling#1").unwrap()["result"],
        "unsettled"
    );
    live_msg
}

#[cfg(feature = "test-transport")]
#[test]
fn event_only_privacy_failure_with_unsettled_sibling_replays_promptly() {
    let dir = TempDir::new().expect("tempdir");
    let (script, log) = write_spy_cmd(dir.path());
    let tape = dir.path().join("privacy_fail.ndjson");
    let responses = write_scripted_responses(
        dir.path(),
        "priv_resp.json",
        &json!([
            {"content": "A clean reply", "finish_reason": "stop",
             "usage": {"input_tokens": 5, "output_tokens": 3, "total_tokens": 8}},
        ]),
    );
    let plan = json!({
        "budget": {"max_agent_calls": 2, "max_cmd_calls": 2, "timeout_secs": 30},
        "commands": {"sibling": {"argv": ["python3", script, log]}},
        "agents": {"helper": base_agent_cfg(json!([]))},
    });
    let helper_call = json!({"type": "call", "id": 41, "kind": "agent", "name": "helper",
                             "payload": {"prompt": "Answer"}});
    let live_msg = record_event_only_privacy_failure(&tape, &responses, &plan, &helper_call);

    let began = Instant::now();
    let mut rep_start = start_msg(&plan, json!({}), json!({}));
    rep_start["max_parallel"] = json!(2);
    let (mut replay, _) = SdkWorker::open_session(
        sdk_cmd(&["--host", "python", "--replay", tape.to_str().unwrap()]),
        &rep_start,
    );
    replay.send(&cmd_call(1, "sibling", "sleep"));
    let mut rep_frames = Vec::new();
    read_until_node_started(&replay, "sibling#1", &mut rep_frames);
    replay.send(&helper_call);
    rep_frames.extend(replay.drain_all());
    assert_eq!(replay.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert!(
        began.elapsed() < Duration::from_secs(5),
        "elapsed={:?}",
        began.elapsed()
    );
    assert!(rep_frames.iter().all(|f| f["type"] != "reply"));
    assert_privacy_node_finished_clean(&rep_frames);
    let rep_fin = find_run_finished(&rep_frames);
    assert_eq!(
        (&rep_fin["error"]["kind"], &rep_fin["error"]["message"]),
        (&json!("internal"), &json!(live_msg))
    );
    assert_eq!(rep_fin["usage"]["total_tokens"], 8);
}
