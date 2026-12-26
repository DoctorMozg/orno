//! Tapes refused before the run starts.

use super::*;

fn write_tape_lines(path: &Path, lines: &[Value]) {
    let mut text = String::new();
    for line in lines {
        text.push_str(&line.to_string());
        text.push('\n');
    }
    std::fs::write(path, text).expect("write tape lines");
}

fn v2_header(host: &str, workflow: Option<&str>, env: Value) -> Value {
    let mut header = json!({
        "type": "header",
        "format_version": 2,
        "host": host,
        "run_id": "run_fixture_v2",
        "clock_ms": 1_700_000_000_000.0,
    });
    header["env"] = env;
    if let Some(wf) = workflow {
        header["workflow"] = json!(wf);
    }
    header
}

fn write_v1_tape(path: &Path) {
    let line = json!({
        "type": "header",
        "format_version": 1,
        "host": "python",
        "run_id": "run_v1",
        "clock_ms": 1_700_000_000_000.0,
        "env": {},
    });
    write_tape_lines(path, &[line]);
}

fn sample_call_line(node_id: &str, order: &[u64]) -> Value {
    json!({
        "type": "call",
        "node_id": node_id,
        "request_hash": "hash_fixture",
        "failure": null,
        "result": {"resolved": {"ok": true, "stdout": "ok\n", "stderr": "", "exit_code": 0, "signal": null, "timed_out": false}},
        "usage": {"total_tokens": 0, "input_tokens": 0, "output_tokens": 0},
        "events": [],
        "order": order,
    })
}

fn write_gapped_tape(path: &Path) {
    write_tape_lines(
        path,
        &[
            v2_header("python", None, json!({})),
            sample_call_line("spy#1", &[1, 2]),
        ],
    );
}

fn run_stage1_refusal(args: &[&str], expected_kind: &str) -> (Value, String) {
    let mut worker = SdkWorker::spawn(sdk_cmd(args));
    worker.close_stdin();
    let frames = worker.drain_all();
    let (status, stderr) = worker.wait_exit(CLEANUP_WAIT);
    assert_eq!(status.code(), Some(1), "stderr={stderr} frames={frames:?}");
    assert_eq!(frames.len(), 1, "expected single refused frame: {frames:?}");
    assert_eq!(frames[0]["type"], "refused", "{frames:?}");
    assert_eq!(frames[0]["kind"], expected_kind, "{frames:?}");
    assert!(!frames[0]["message"].as_str().unwrap().is_empty());
    (frames[0].clone(), stderr)
}

fn run_stage2_refusal(args: &[&str], start: &Value, expected_kind: &str) -> (Value, String) {
    let mut worker = SdkWorker::spawn(sdk_cmd(args));
    let ready = worker.next_frame().expect("ready frame");
    assert_eq!(ready["type"], "ready", "{ready}");
    worker.send(start);
    let rest = worker.drain_all();
    let (status, stderr) = worker.wait_exit(CLEANUP_WAIT);
    assert_eq!(status.code(), Some(1), "stderr={stderr} rest={rest:?}");
    assert!(rest.iter().all(|f| f["type"] != "started"), "{rest:?}");
    assert_eq!(rest.len(), 1, "expected single refused frame: {rest:?}");
    assert_eq!(rest[0]["type"], "refused", "{rest:?}");
    assert_eq!(rest[0]["kind"], expected_kind, "{rest:?}");
    assert!(!rest[0]["message"].as_str().unwrap().is_empty());
    (rest[0].clone(), stderr)
}

#[cfg(unix)]
fn write_mcp_fixture(path: &Path) {
    std::fs::write(
        path,
        r#"
import json, sys
for line in sys.stdin:
    msg = json.loads(line)
    if msg["method"] == "initialize":
        result = {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}},
                  "serverInfo": {"name": "first", "version": "1"}}
    elif msg["method"] == "tools/list":
        result = {"tools": []}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}), flush=True)
"#,
    )
    .expect("write MCP fixture");
}

fn check_stage1_flag_refusals(dir: &Path, existing: &Path) {
    let a = dir.join("a.ndjson");
    let b = dir.join("b.ndjson");
    let (a_s, b_s) = (a.to_str().unwrap(), b.to_str().unwrap());
    let ex_s = existing.to_str().unwrap();

    run_stage1_refusal(
        &["--host", "python", "--replay", a_s, "--resume", b_s],
        "invalid_options",
    );
    run_stage1_refusal(
        &["--host", "python", "--replay", a_s, "--record", b_s],
        "invalid_options",
    );
    run_stage1_refusal(&["--record", b_s], "invalid_options");
    run_stage1_refusal(&["--host", "ruby", "--record", b_s], "invalid_options");
    run_stage1_refusal(
        &["--host", "python", "--resume", ex_s, "--record", ex_s],
        "invalid_options",
    );
    #[cfg(unix)]
    {
        let link = dir.join("link.ndjson");
        std::os::unix::fs::symlink(existing, &link).expect("symlink");
        let link_s = link.to_str().unwrap();
        run_stage1_refusal(
            &["--host", "python", "--resume", ex_s, "--record", link_s],
            "invalid_options",
        );
    }
    run_stage1_refusal(&["--host", "python", "--replay", a_s], "tape_io");
    run_stage1_refusal(&["--host", "python", "--record", ex_s], "tape_io");
    assert_eq!(std::fs::read_to_string(existing).unwrap(), "keep");
}

fn check_stage1_io_and_solo_record(dir: &Path) {
    let existing = dir.join("existing.ndjson");
    std::fs::write(&existing, "keep").expect("write existing");
    check_stage1_flag_refusals(dir, &existing);

    let plan = json!({"budget": {"max_agent_calls": 1, "timeout_secs": 10}});
    let missing_parent = dir.join("no_such_dir").join("out.ndjson");
    run_stage2_refusal(
        &[
            "--host",
            "python",
            "--record",
            missing_parent.to_str().unwrap(),
        ],
        &start_msg(&plan, json!({}), json!({})),
        "tape_io",
    );

    let solo = dir.join("solo.ndjson");
    let cmd = sdk_cmd(&["--host", "python", "--record", solo.to_str().unwrap()]);
    let (mut worker, _) = SdkWorker::open_session(cmd, &start_msg(&plan, json!({}), json!({})));
    worker.send(&json!({"type": "finish", "output": "ok"}));
    drop(worker.drain_all());
    assert!(worker.wait_exit(CLEANUP_WAIT).0.success());
    assert!(solo.exists());
}

fn build_bad_format_tapes(dir: &Path) -> Vec<(&'static str, String, &'static str)> {
    let v1 = dir.join("v1_src.ndjson");
    write_v1_tape(&v1);
    let gap = dir.join("gap_src.ndjson");
    write_gapped_tape(&gap);
    let hdr = v2_header("python", None, json!({}));
    let refused_hdr = json!({
        "type": "header", "format_version": 2, "host": "python", "run_id": "run_r",
        "clock_ms": 1_700_000_000_000.0, "env": {},
        "refused": {"kind": "preflight_failed", "message": "blocked"},
    });
    let dup_body = format!(
        "{hdr}\n{}\n{}\n",
        sample_call_line("secret_agent_42#1", &[0, 1]),
        sample_call_line("secret_agent_42#1", &[2, 3])
    );
    let mut tapes = vec![
        (
            "v1.ndjson",
            std::fs::read_to_string(&v1).unwrap(),
            "it is version 1; record the run again with this build",
        ),
        (
            "gap.ndjson",
            std::fs::read_to_string(&gap).unwrap(),
            "position 0 is missing",
        ),
        (
            "corrupt.ndjson",
            format!("{hdr}\nnot-json {{\"canary\":\"SECRET_BODY_CANARY\"}}\n"),
            "recording body is malformed",
        ),
        (
            "dup.ndjson",
            dup_body,
            "recording contains a duplicate call entry",
        ),
        (
            "refused_torn.ndjson",
            format!("{refused_hdr}\n{{\"type\":\"call\","),
            "a refused recording must not contain trailing data",
        ),
    ];
    tapes.extend(build_bad_marker_tapes(&hdr));
    tapes
}

fn build_bad_marker_tapes(hdr: &Value) -> Vec<(&'static str, String, &'static str)> {
    let drain_ev = json!({"type": "run_event", "phase": "drain", "position": 0, "event": {"type": "mcp_server_exited", "run_id": "run_fixture_v2", "server": "s"}});
    let bad_sf = json!({"type": "startup_failed", "failure": {"kind": "replay_miss", "node_id": "a#1", "reason": "bad"}});
    let mcp_sf = json!({"type": "startup_failed", "failure": {"kind": "mcp_server_failed", "server": "s", "reason": "boom"}});
    let tok_bb = json!({"type": "budget_breached", "kind": "tokens"});
    let wc_bb = json!({"type": "budget_breached", "kind": "wall_clock"});
    let intr = json!({"type": "interrupted", "stage": "during_script", "run_started": true});
    vec![
        (
            "bad_sf_kind.ndjson",
            format!("{hdr}\n{bad_sf}\n"),
            "startup failure marker must record an mcp_server_failed error",
        ),
        (
            "bad_sf_phase.ndjson",
            format!("{hdr}\n{drain_ev}\n{mcp_sf}\n"),
            "a startup failure recording may only contain before-phase run events",
        ),
        (
            "bad_bb_kind.ndjson",
            format!("{hdr}\n{tok_bb}\n"),
            "recording budget breach marker must be wall_clock",
        ),
        (
            "bad_bb_combo.ndjson",
            format!("{hdr}\n{intr}\n{wc_bb}\n"),
            "recording cannot combine budget breach with interruption or startup failure",
        ),
    ]
}

fn check_stage1_safe_tape_format_refusals(dir: &Path) {
    for (name, body, expected_msg) in build_bad_format_tapes(dir) {
        let path = dir.join(name);
        std::fs::write(&path, body).expect("write bad tape");
        let args = ["--host", "python", "--replay", path.to_str().unwrap()];
        let (frame, stderr) = run_stage1_refusal(&args, "tape_format");
        let msg = frame["message"].as_str().expect("refused message");
        assert_eq!(msg, expected_msg, "{name}: unexpected Stage 1 refusal");
        let combined = format!("{frame} {stderr}");
        assert!(
            !combined.contains("SECRET_BODY_CANARY"),
            "{name}: {combined}"
        );
        assert!(!combined.contains("secret_agent_42"), "{name}: {combined}");
    }
}

fn check_stage2_option_and_plan_refusals() {
    let bad_hook = json!({
        "type": "start",
        "plan": {"budget": {"max_agent_calls": 1, "timeout_secs": 10}},
        "env": {}, "secrets": {}, "hooks": ["before_dinner"],
    });
    let (refused, _) = run_stage2_refusal(&["--host", "python"], &bad_hook, "invalid_options");
    let msg = refused["message"].as_str().unwrap();
    assert!(msg.contains("start") && msg.contains("hooks"), "{msg}");
    assert!(!msg.contains("before_dinner"), "{msg}");

    run_stage2_refusal(
        &["--host", "python"],
        &json!({"type": "finish"}),
        "invalid_options",
    );

    let bad_plan = json!({"budget": {"max_agent_calls": 1, "timeout_secs": 0}});
    let bad_start = start_msg(&bad_plan, json!({}), json!({}));
    run_stage2_refusal(&["--host", "python"], &bad_start, "plan_invalid");
}

fn check_stage2_identity_refusals(dir: &Path) {
    let wf_tape = dir.join("wf.ndjson");
    write_tape_lines(
        &wf_tape,
        &[v2_header(
            "python",
            Some("wf-alpha"),
            json!({"TARGET": "alpha"}),
        )],
    );
    let wf_s = wf_tape.to_str().unwrap();
    let alpha_env = json!({"TARGET": "alpha"});

    let wrong_wf =
        json!({"workflow": "wf-beta", "budget": {"max_agent_calls": 1, "timeout_secs": 10}});
    let (wf_ref, _) = run_stage2_refusal(
        &["--host", "python", "--replay", wf_s],
        &start_msg(&wrong_wf, alpha_env.clone(), json!({})),
        "tape_identity",
    );
    let wf_msg = wf_ref["message"].as_str().unwrap();
    assert!(!wf_msg.contains("wf-alpha") && !wf_msg.contains("wf-beta"));

    let no_wf_tape = dir.join("no_wf.ndjson");
    write_tape_lines(&no_wf_tape, &[v2_header("python", None, json!({}))]);
    let plain = json!({"budget": {"max_agent_calls": 1, "timeout_secs": 10}});
    run_stage2_refusal(
        &["--host", "node", "--replay", no_wf_tape.to_str().unwrap()],
        &start_msg(&plain, json!({}), json!({})),
        "tape_identity",
    );

    let pii = json!({"workflow": "wf-alpha", "budget": {"max_agent_calls": 1, "timeout_secs": 10}, "middleware": {"pii": {}}});
    run_stage2_refusal(
        &["--host", "python", "--replay", wf_s],
        &start_msg(&pii, alpha_env, json!({})),
        "tape_identity",
    );

    let ok_wf =
        json!({"workflow": "wf-alpha", "budget": {"max_agent_calls": 1, "timeout_secs": 10}});
    let (env_ref, _) = run_stage2_refusal(
        &["--host", "python", "--replay", wf_s],
        &start_msg(&ok_wf, json!({"TARGET": "beta"}), json!({})),
        "tape_identity",
    );
    let env_msg = env_ref["message"].as_str().unwrap();
    assert!(!env_msg.contains("TARGET") && !env_msg.contains("alpha") && !env_msg.contains("beta"));
}

fn check_stage2_privacy_refusals(dir: &Path) {
    let plain = json!({"budget": {"max_agent_calls": 1, "timeout_secs": 10}});
    let priv_out = dir.join("priv_refused.ndjson");
    let priv_s = priv_out.to_str().unwrap();
    let secret = json!({"S": "secret-val-99"});
    run_stage2_refusal(
        &["--host", "python", "--record", priv_s],
        &start_msg(&plain, json!({"E": "secret-val-99"}), secret.clone()),
        "tape_privacy",
    );
    assert!(!priv_out.exists());
    let leaky_wf = json!({"workflow": "wf-secret-val-99", "budget": {"max_agent_calls": 1, "timeout_secs": 10}});
    run_stage2_refusal(
        &["--host", "python", "--record", priv_s],
        &start_msg(&leaky_wf, json!({}), secret),
        "tape_privacy",
    );
    assert!(!priv_out.exists());
}

fn check_cli_replay_on_refused_tape(dir: &Path, tape: &Path, plan: &Value, expected_msg: &str) {
    let sentinel = dir.join("preflight_sentinel");
    let js_path = dir.join("preflight_replay.js");
    let js = format!(
        r#"
export function plan() {{
  return {plan};
}}
export async function run(ctx) {{
  await ctx.cmd.sentinel([]);
  return "ran";
}}
"#,
        plan = serde_json::to_string(plan).expect("serialize plan JSON"),
    );
    std::fs::write(&js_path, js).expect("write preflight_replay.js");
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_orno"));
    cmd.args([
        "replay",
        tape.to_str().unwrap(),
        "--script",
        js_path.to_str().unwrap(),
    ]);
    let (status, stdout, stderr) = run_command_bounded(cmd, FRAME_WAIT);
    assert_eq!(status.code(), Some(1), "stdout={stdout} stderr={stderr}");
    assert!(stdout.is_empty(), "expected empty stdout: {stdout}");
    assert!(!stderr.is_empty(), "expected refusal on stderr");
    assert!(
        stderr.contains("preflight_failed"),
        "stderr did not name refusal kind `preflight_failed`: {stderr}"
    );
    assert!(
        stderr.contains(expected_msg),
        "stderr did not name refusal `{expected_msg}`: {stderr}"
    );
    assert!(!stderr.contains("secret-preflight-canary"), "{stderr}");
    assert!(!sentinel.exists(), "refused replay must not execute run()");
}

fn check_preflight_refusal_and_replay(dir: &Path) {
    let tape = dir.join("preflight.ndjson");
    let sentinel = dir.join("preflight_sentinel");
    let tape_s = tape.to_str().unwrap();
    let canary = "secret-preflight-canary";
    let plan = json!({
        "workflow": "preflight-refusal-demo",
        "budget": {"max_agent_calls": 1, "max_cmd_calls": 1, "timeout_secs": 10},
        "git": {"repo": format!("missing-{canary}"), "max_worktrees": 1, "merge_into": []},
        "commands": {"sentinel": {"argv": [
            "python3", "-c", "import sys; open(sys.argv[1], 'w').write('ran')", sentinel
        ]}},
    });
    let (live_ref, live_err) = run_stage2_refusal(
        &["--host", "python", "--record", tape_s],
        &start_msg(&plan, json!({}), json!({"P": canary})),
        "preflight_failed",
    );
    assert!(!live_ref.to_string().contains(canary) && !live_err.contains(canary));

    let lines = read_tape_lines(&tape);
    assert_eq!(lines.len(), 1, "refused tape must be a single header line");
    assert_eq!(lines[0]["refused"]["kind"], "preflight_failed");
    assert_eq!(lines[0]["refused"]["message"], live_ref["message"]);
    assert!(!std::fs::read_to_string(&tape).unwrap().contains(canary));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&tape).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    let (rep_ref, _) = run_stage2_refusal(
        &["--host", "python", "--replay", tape_s],
        &start_msg(&plan, json!({}), json!({})),
        "preflight_failed",
    );
    assert_eq!(rep_ref["message"], live_ref["message"]);
    check_cli_replay_on_refused_tape(dir, &tape, &plan, live_ref["message"].as_str().unwrap());
}

#[cfg(unix)]
fn check_open_stdin_sigterm() {
    let mut open_worker = SdkWorker::spawn(sdk_cmd(&["--host", "python"]));
    assert_eq!(open_worker.next_frame().unwrap()["type"], "ready");
    send_sigterm(open_worker.child.id());
    let rest = open_worker.drain_all();
    let (status, _) = open_worker.wait_exit(Duration::from_secs(5));
    assert_eq!(status.code(), Some(143));
    assert!(
        rest.is_empty(),
        "open-stdin SIGTERM emits no frames: {rest:?}"
    );
}

#[cfg(unix)]
fn slow_mcp_plan(first: &Path, started_flag: &Path) -> Value {
    json!({
        "budget": {"max_agent_calls": 1, "timeout_secs": 20},
        "agents": {"user": {
            "model": "m", "provider": "openai", "allowed_tools": ["mcp.first.*", "mcp.slow.*"],
            "policy": {"max_iterations": 1, "max_total_tokens": 1000, "max_tool_calls": 1,
                       "max_subagent_depth": 0, "allow_mutations": true, "allow_network": true,
                       "max_parse_retries": 0},
        }},
        "mcp_servers": {
            "first": {"transport": "stdio", "command": ["python3", first]},
            "slow": {"transport": "stdio", "command": ["sh", "-c", "touch \"$1\"; exec sleep 15", "mcp", started_flag]},
        },
    })
}

#[cfg(unix)]
fn record_mcp_sigterm_before_started(tape: &Path, started_flag: &Path, plan: &Value) {
    let mut live = SdkWorker::spawn(sdk_cmd(&[
        "--host",
        "python",
        "--record",
        tape.to_str().unwrap(),
    ]));
    assert_eq!(live.next_frame().unwrap()["type"], "ready");
    live.send(&start_msg(plan, json!({}), json!({})));
    let deadline = Instant::now() + Duration::from_secs(8);
    while !started_flag.exists() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(started_flag.exists(), "slow MCP server did not start");
    send_sigterm(live.child.id());
    let live_rest = live.drain_all();
    assert_eq!(live.wait_exit(Duration::from_secs(8)).0.code(), Some(143));
    assert!(
        live_rest
            .iter()
            .all(|f| f["type"] != "started" && f["type"] != "refused")
    );
    let live_events = event_payloads(&live_rest);
    assert!(live_events.iter().any(|e| e["type"] == "run_started"));
    assert_eq!(
        live_events.last().unwrap()["failed_nodes"],
        json!(["<interrupted>"])
    );
}

#[cfg(unix)]
fn check_mcp_sigterm_before_started(dir: &Path) {
    let first = dir.join("first.py");
    let started_flag = dir.join("mcp_started");
    let tape = dir.join("mcp_sig.ndjson");
    write_mcp_fixture(&first);
    let plan = slow_mcp_plan(&first, &started_flag);
    record_mcp_sigterm_before_started(&tape, &started_flag, &plan);

    let tape_lines = read_tape_lines(&tape);
    assert!(tape_lines.iter().any(|l| l["type"] == "interrupted"
        && l["stage"] == "before_script"
        && l["run_started"] == false));

    let mut replay = SdkWorker::spawn(sdk_cmd(&[
        "--host",
        "python",
        "--replay",
        tape.to_str().unwrap(),
    ]));
    assert_eq!(replay.next_frame().unwrap()["type"], "ready");
    replay.send(&start_msg(&plan, json!({}), json!({})));
    let rep_rest = replay.drain_all();
    assert_eq!(replay.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert!(rep_rest.iter().all(|f| f["type"] != "started"));
    let rep_events = event_payloads(&rep_rest);
    assert!(
        !rep_events.is_empty(),
        "expected Before MCP events in replay: {rep_rest:?}"
    );
    assert!(
        rep_events
            .iter()
            .any(|e| e["type"] == "mcp_server_starting"),
        "expected mcp_server_starting in replayed Before prefix: {rep_events:?}"
    );
    assert!(
        rep_events
            .iter()
            .all(|e| e["type"] != "run_started" && e["type"] != "run_finished")
    );
    assert_eq!(
        rep_rest.last().unwrap(),
        &json!({"type": "finished", "ok": false, "error": "run was interrupted"})
    );
}

#[cfg(unix)]
fn assert_mcp_startup_failed_events(label: &str, frames: &[Value]) {
    let events = event_payloads(frames);
    assert!(
        !events.is_empty(),
        "{label}: expected non-empty startup failure events: {frames:?}"
    );
    let started_pos = events
        .iter()
        .position(|e| e["type"] == "run_started")
        .unwrap_or_else(|| panic!("{label}: missing run_started: {events:?}"));
    let finished_pos = events
        .iter()
        .position(|e| e["type"] == "run_finished")
        .unwrap_or_else(|| panic!("{label}: missing run_finished: {events:?}"));
    assert!(
        started_pos < finished_pos,
        "{label}: expected run_started before run_finished: {events:?}"
    );
    assert_eq!(
        events[finished_pos]["error"]["kind"], "mcp_server_failed",
        "{label}: unexpected run_finished error: {}",
        events[finished_pos]
    );
}

#[cfg(unix)]
fn check_mcp_startup_failed_parity(dir: &Path) {
    let tape = dir.join("mcp_fail.ndjson");
    let plan = json!({
        "budget": {"max_agent_calls": 1, "timeout_secs": 15},
        "agents": {"user": {
            "model": "m", "provider": "openai", "allowed_tools": ["mcp.broken.*"],
            "policy": {"max_iterations": 1, "max_total_tokens": 1000, "max_tool_calls": 1,
                       "max_subagent_depth": 0, "allow_mutations": true, "allow_network": true,
                       "max_parse_retries": 0},
        }},
        "mcp_servers": {"broken": {"transport": "stdio", "command": ["false"]}},
    });
    let mut live = SdkWorker::spawn(sdk_cmd(&[
        "--host",
        "python",
        "--record",
        tape.to_str().unwrap(),
    ]));
    let live_ready = live.next_frame().unwrap();
    live.send(&start_msg(&plan, json!({}), json!({})));
    let live_rest = live.drain_all();
    assert_eq!(live.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert!(
        live_rest
            .iter()
            .all(|f| f["type"] != "started" && f["type"] != "refused")
    );
    assert!(
        read_tape_lines(&tape)
            .iter()
            .any(|l| l["type"] == "startup_failed" && l["failure"]["kind"] == "mcp_server_failed")
    );

    let mut replay = SdkWorker::spawn(sdk_cmd(&[
        "--host",
        "python",
        "--replay",
        tape.to_str().unwrap(),
    ]));
    assert_eq!(replay.next_frame().unwrap()["run_id"], live_ready["run_id"]);
    replay.send(&start_msg(&plan, json!({}), json!({})));
    let rep_rest = replay.drain_all();
    assert_eq!(replay.wait_exit(CLEANUP_WAIT).0.code(), Some(1));
    assert!(
        rep_rest
            .iter()
            .all(|f| f["type"] != "started" && f["type"] != "refused")
    );
    assert_mcp_startup_failed_events("live", &live_rest);
    assert_mcp_startup_failed_events("replay", &rep_rest);
    assert_eq!(event_payloads(&live_rest), event_payloads(&rep_rest));
}

#[test]
fn pre_start_refusals_safe_stage1_errors_open_stdin_signal_and_startup_parity() {
    let dir = TempDir::new().expect("tempdir");
    check_stage1_io_and_solo_record(dir.path());
    check_stage1_safe_tape_format_refusals(dir.path());
    check_stage2_option_and_plan_refusals();
    check_stage2_identity_refusals(dir.path());
    check_stage2_privacy_refusals(dir.path());
    check_preflight_refusal_and_replay(dir.path());
    #[cfg(unix)]
    {
        check_open_stdin_sigterm();
        check_mcp_sigterm_before_started(dir.path());
        check_mcp_startup_failed_parity(dir.path());
    }
}
