//! Servers started by the first call the recording cannot answer.

use super::*;

const INIT_CANARY: &str = "mcp-secret-init-canary-999";

fn read_lines(path: &Path) -> Vec<String> {
    match std::fs::read_to_string(path) {
        Ok(text) => text
            .lines()
            .filter(|line| !line.is_empty())
            .map(str::to_owned)
            .collect(),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(err) => panic!("read {}: {err}", path.display()),
    }
}

fn echo_tool_call(id: &str, msg: &str) -> OrnoChatToolCall {
    OrnoChatToolCall {
        call_id: id.to_owned(),
        fn_name: "mcp_fixture_echo".to_owned(),
        fn_arguments: json!({"message": msg}),
    }
}

struct RoutingTransport;

#[async_trait]
impl LlmTransport for RoutingTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        let has_result = req
            .messages
            .iter()
            .any(|m| matches!(m, OrnoChatMessage::ToolResult { .. }));
        let has_echo = req.tools.iter().any(|t| t.name == "mcp_fixture_echo");
        match (req.prompt.as_ref(), has_result) {
            ("go-parent", false) => {
                assert!(has_echo, "root wildcard not expanded: {:?}", req.tools);
                Ok(LlmResponse::tool_calls(vec![
                    echo_tool_call("c-parent", "from-parent"),
                    OrnoChatToolCall {
                        call_id: "c-sub".to_owned(),
                        fn_name: "subagent_child".to_owned(),
                        fn_arguments: json!({"prompt": "go-child"}),
                    },
                ]))
            },
            ("go-parent", true) => Ok(LlmResponse::text("parent-done")),
            ("go-child", false) => {
                assert!(has_echo, "subagent wildcard not expanded: {:?}", req.tools);
                Ok(LlmResponse::tool_calls(vec![echo_tool_call(
                    "c-child",
                    "from-child",
                )]))
            },
            ("go-child", true) => Ok(LlmResponse::text("child-done")),
            ("go-sibling", false) => {
                assert!(has_echo, "sibling wildcard not expanded: {:?}", req.tools);
                Ok(LlmResponse::tool_calls(vec![echo_tool_call(
                    "c-sib",
                    "from-sibling",
                )]))
            },
            ("go-sibling", true) => Ok(LlmResponse::text("sibling-done")),
            (other, _) => Ok(LlmResponse::text(format!("reply:{other}"))),
        }
    }
}

fn simple_mcp_plan(script: &Path, spawns: &Path, pid: &Path, extras: &[(&str, &str)]) -> Value {
    json!({
        "budget": {"max_agent_calls": 4, "max_cmd_calls": 4, "timeout_secs": 30},
        "commands": {"step_a": {"argv": ["echo"]}},
        "agents": {"worker": mcp_agent(&["mcp.fixture.*"], 0)},
        "mcp_servers": {
            "fixture": mcp_server_cfg(
                script,
                &[("FAKE_SPAWN_LOG", spawns), ("FAKE_PID_FILE", pid)],
                extras,
            ),
        },
    })
}

#[tokio::test]
async fn deferred_mcp_all_hit_resume_spawns_zero_servers() {
    let dir = tempfile::tempdir().unwrap();
    let mut pids = PidCleanup::new(dir.path());
    let spawns = dir.path().join("spawns.log");
    let pid_file = pids.watch(dir.path().join("server.pid"));
    let declaration = simple_mcp_plan(pids.script(), &spawns, &pid_file, &[]);
    let script = vm(
        dir.path(),
        &declaration,
        "return (await ctx.agent.worker('hi')).text;",
    )
    .await;
    let tape = dir.path().join("seed.ndjson");
    let run_id = new_run_id();
    let spec = PipelineSpec::from_plan_value(declaration.clone(), &[]).unwrap();
    let rec_sink = Arc::new(InMemorySink::new());
    let recorder = create_recorder_with_hooks(
        &tape,
        &spec,
        &run_id,
        rec_sink.clone(),
        TapeIoHooks::default(),
    )
    .await;
    let transport = ScriptedTransport::new(vec![
        LlmResponse::tool_calls(vec![echo_tool_call("c1", "hi")]),
        LlmResponse::text("echoed"),
    ]);
    let run = start_prepared(StartParams {
        declaration: declaration.clone(),
        sink: rec_sink,
        redactor: Arc::default(),
        transport: Arc::new(transport),
        run_id: run_id.clone(),
        tape: ScriptTape {
            recorder: Some(recorder),
            replay: None,
        },
        max_parallel: 2,
    })
    .await;
    let (_, signal) = cancel_pair();
    let rec_done = timeout(WAIT, run.run(&script, &signal)).await.unwrap();
    assert!(rec_done.outcome.ok);
    assert_eq!(rec_done.outcome.output, Some(json!("echoed")));
    assert_eq!(count_lines(&spawns), 1);

    clear_file(&spawns);
    assert_all_hit_resume_spawns_none(declaration, &script, run_id, &tape, &spawns).await;
    wait_all_pids_dead(&pid_file, pids.script(), true, Duration::from_secs(2)).await;
    pids.disarm();
}

async fn assert_all_hit_resume_spawns_none(
    declaration: Value,
    script: &ScriptVm,
    run_id: String,
    tape: &Path,
    spawns: &Path,
) {
    let resume_sink = Arc::new(InMemorySink::new());
    let resumed = start_prepared(StartParams {
        declaration,
        sink: resume_sink.clone(),
        redactor: Arc::default(),
        transport: Arc::new(ScriptedTransport::new(vec![])),
        run_id,
        tape: ScriptTape {
            recorder: None,
            replay: Some(ReplayTape::load(tape, OnMiss::GoLive).unwrap()),
        },
        max_parallel: 2,
    })
    .await;
    let (_, signal) = cancel_pair();
    let done = timeout(WAIT, resumed.run(script, &signal)).await.unwrap();
    assert!(done.outcome.ok);
    assert_eq!(done.outcome.output, Some(json!("echoed")));
    assert_eq!(count_lines(spawns), 0);
    assert!(mcp_lifecycle(&resume_sink.snapshot()).is_empty());
}

fn subagent_mcp_plan(script: &Path, spawns: &Path, calls: &Path, pid: &Path) -> Value {
    json!({
        "budget": {"max_agent_calls": 6, "max_cmd_calls": 4, "timeout_secs": 30},
        "commands": {"step_a": {"argv": ["echo"]}},
        "agents": {
            "parent": mcp_agent(&["mcp.fixture.*", "subagent.child"], 1),
            "child": mcp_agent(&["mcp.fixture.*"], 0),
            "sibling": mcp_agent(&["mcp.fixture.*"], 0),
        },
        "mcp_servers": {
            "fixture": mcp_server_cfg(
                script,
                &[
                    ("FAKE_SPAWN_LOG", spawns),
                    ("FAKE_CALL_LOG", calls),
                    ("FAKE_PID_FILE", pid),
                ],
                &[],
            ),
        },
    })
}

async fn run_resume_recording(
    declaration: &Value,
    script: &ScriptVm,
    source_tape: &Path,
    dest_tape: &Path,
) -> (orno_core::execution::RunCompletion, Arc<InMemorySink>) {
    let spec = PipelineSpec::from_plan_value(declaration.clone(), &[]).unwrap();
    let replay = ReplayTape::load(source_tape, OnMiss::GoLive).unwrap();
    let run_id = replay.header().run_id.clone();
    let sink = Arc::new(InMemorySink::new());
    let recorder = create_recorder_with_hooks(
        dest_tape,
        &spec,
        &run_id,
        sink.clone(),
        TapeIoHooks::default(),
    )
    .await;
    let run = start_prepared(StartParams {
        declaration: declaration.clone(),
        sink: sink.clone(),
        redactor: Arc::default(),
        transport: Arc::new(RoutingTransport),
        run_id,
        tape: ScriptTape {
            recorder: Some(recorder),
            replay: Some(replay),
        },
        max_parallel: 4,
    })
    .await;
    let (_, signal) = cancel_pair();
    let done = timeout(WAIT, run.run(script, &signal)).await.unwrap();
    (done, sink)
}

async fn record_seed_step_a(dir: &Path, declaration: &Value, seed_tape: &Path) {
    let seed_vm = vm(
        dir,
        declaration,
        "return (await ctx.cmd.step_a(['seed'])).stdout.trim();",
    )
    .await;
    let spec = PipelineSpec::from_plan_value(declaration.clone(), &[]).unwrap();
    let run_id = new_run_id();
    let seed_sink = Arc::new(InMemorySink::new());
    let recorder = create_recorder_with_hooks(
        seed_tape,
        &spec,
        &run_id,
        seed_sink.clone(),
        TapeIoHooks::default(),
    )
    .await;
    let seed_run = start_prepared(StartParams {
        declaration: declaration.clone(),
        sink: seed_sink,
        redactor: Arc::default(),
        transport: Arc::new(RoutingTransport),
        run_id,
        tape: ScriptTape {
            recorder: Some(recorder),
            replay: None,
        },
        max_parallel: 2,
    })
    .await;
    let (_, signal) = cancel_pair();
    assert!(
        timeout(WAIT, seed_run.run(&seed_vm, &signal))
            .await
            .unwrap()
            .outcome
            .ok
    );
}

fn assert_deferred_startup_order(events: &[EventEnvelope]) {
    let step_a_done = events
        .iter()
        .position(
            |e| matches!(&e.event, Event::NodeFinished { node_id, .. } if node_id == "step_a#1"),
        )
        .expect("step_a#1 NodeFinished");
    let first_agent_started = events
        .iter()
        .position(|e| {
            matches!(
                &e.event,
                Event::NodeStarted { node_id, .. }
                if node_id == "parent#1" || node_id == "sibling#1"
            )
        })
        .expect("live agent NodeStarted");
    let mcp_starting = events
        .iter()
        .position(|e| {
            matches!(
                &e.event,
                Event::McpServerStarting { server, .. } if server == "fixture"
            )
        })
        .expect("fixture McpServerStarting");
    assert!(
        step_a_done < mcp_starting,
        "prefix command NodeFinished ({step_a_done}) must precede McpServerStarting ({mcp_starting})"
    );
    assert!(
        first_agent_started < mcp_starting,
        "first live agent NodeStarted ({first_agent_started}) must precede McpServerStarting ({mcp_starting})"
    );
}

fn assert_combined_tape_drain_mcp_events(combined: &Path) {
    let mcp_lines: Vec<Value> = std::fs::read_to_string(combined)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .filter(|l| l["type"] == "run_event")
        .filter(|l| {
            matches!(
                l["event"]["type"].as_str(),
                Some(
                    "mcp_server_starting"
                        | "mcp_server_handshaked"
                        | "mcp_server_shutting_down"
                        | "mcp_server_exited"
                )
            )
        })
        .collect();
    assert_eq!(mcp_lines.len(), 4, "expected 4 MCP lines: {mcp_lines:?}");
    for line in &mcp_lines {
        assert_eq!(line["phase"], "drain", "expected drain phase: {line}");
        assert!(
            line["position"].as_u64().is_some(),
            "expected positioned drain run_event: {line}"
        );
    }
    let recorded_types: Vec<&str> = mcp_lines
        .iter()
        .filter_map(|l| l["event"]["type"].as_str())
        .collect();
    assert_eq!(
        recorded_types,
        [
            "mcp_server_starting",
            "mcp_server_handshaked",
            "mcp_server_shutting_down",
            "mcp_server_exited",
        ]
    );
}

fn assert_deferred_startup_ordering_and_tape(events: &[EventEnvelope], combined: &Path) {
    assert_deferred_startup_order(events);
    assert_combined_tape_drain_mcp_events(combined);
}

#[tokio::test]
async fn deferred_mcp_miss_activates_once_expands_wildcards_for_root_and_subagent_and_replays() {
    let dir = tempfile::tempdir().unwrap();
    let mut pids = PidCleanup::new(dir.path());
    let spawns = dir.path().join("spawns.log");
    let calls = dir.path().join("calls.log");
    let pid = pids.watch(dir.path().join("server.pid"));
    let declaration = subagent_mcp_plan(pids.script(), &spawns, &calls, &pid);
    let seed_tape = dir.path().join("seed.ndjson");
    record_seed_step_a(dir.path(), &declaration, &seed_tape).await;

    let resume_body = r#"
            const a = (await ctx.cmd.step_a(["seed"])).stdout.trim();
            const [p, s] = await Promise.all([
                ctx.agent.parent("go-parent"),
                ctx.agent.sibling("go-sibling"),
            ]);
            return { a, p: p.text, s: s.text };
        "#;
    let resume_vm = vm(dir.path(), &declaration, resume_body).await;
    clear_file(&spawns);
    clear_file(&calls);
    let combined = dir.path().join("combined.ndjson");
    let (done, sink) = run_resume_recording(&declaration, &resume_vm, &seed_tape, &combined).await;
    assert!(done.outcome.ok, "{done:?}");
    assert_eq!(
        done.outcome.output,
        Some(json!({"a": "seed", "p": "parent-done", "s": "sibling-done"}))
    );
    assert_eq!(count_lines(&spawns), 1);
    let invoked = read_lines(&calls);
    for expected in ["echo:from-parent", "echo:from-child", "echo:from-sibling"] {
        assert!(invoked.iter().any(|c| c == expected), "{invoked:?}");
    }
    let live_events = sink.snapshot();
    assert_eq!(mcp_lifecycle(&live_events), full_lifecycle("fixture"));
    assert_deferred_startup_ordering_and_tape(&live_events, &combined);

    assert_combined_strict_replay_and_second_resume(
        dir.path(),
        &declaration,
        &resume_vm,
        &combined,
        (&spawns, &calls),
    )
    .await;
    wait_all_pids_dead(&pid, pids.script(), true, Duration::from_secs(2)).await;
    pids.disarm();
}

async fn assert_combined_strict_replay_and_second_resume(
    dir: &Path,
    declaration: &Value,
    resume_vm: &ScriptVm,
    combined: &Path,
    logs: (&Path, &Path),
) {
    let (spawns, calls) = logs;
    clear_file(spawns);
    clear_file(calls);
    let (_, signal) = cancel_pair();
    let replay_sink = Arc::new(InMemorySink::new());
    let (replayed, cancelled) = replay_vm(
        declaration,
        resume_vm,
        combined,
        replay_sink.clone(),
        &signal,
    )
    .await;
    assert!(replayed.ok && !cancelled);
    assert_eq!(
        replayed.output,
        Some(json!({"a": "seed", "p": "parent-done", "s": "sibling-done"}))
    );
    assert_eq!(count_lines(spawns), 0);
    assert!(read_lines(calls).is_empty());
    assert_eq!(
        mcp_lifecycle(&replay_sink.snapshot()),
        full_lifecycle("fixture")
    );

    clear_file(spawns);
    clear_file(calls);
    let second_body = r#"
            const a = (await ctx.cmd.step_a(["miss-before-mcp"])).stdout.trim();
            const [p, s] = await Promise.all([
                ctx.agent.parent("go-parent"),
                ctx.agent.sibling("go-sibling"),
            ]);
            return { a, p: p.text, s: s.text };
        "#;
    let second_vm = vm(dir, declaration, second_body).await;
    let second_tape = dir.join("second_resume.ndjson");
    let (second_done, second_sink) =
        run_resume_recording(declaration, &second_vm, combined, &second_tape).await;
    assert!(second_done.outcome.ok, "{second_done:?}");
    assert_eq!(count_lines(spawns), 1);
    assert_eq!(
        mcp_lifecycle(&second_sink.snapshot()),
        full_lifecycle("fixture")
    );
}

#[tokio::test]
async fn deferred_mcp_non_agent_miss_spawns_zero_servers() {
    let dir = tempfile::tempdir().unwrap();
    let mut pids = PidCleanup::new(dir.path());
    let spawns = dir.path().join("spawns.log");
    let pid = pids.watch(dir.path().join("server.pid"));
    let declaration = simple_mcp_plan(pids.script(), &spawns, &pid, &[]);
    let seed_tape = dir.path().join("seed.ndjson");
    let spec = PipelineSpec::from_plan_value(declaration.clone(), &[]).unwrap();
    let run_id = new_run_id();
    write_empty_seed(&seed_tape, &spec, &run_id).await;

    let script = vm(
        dir.path(),
        &declaration,
        "return (await ctx.cmd.step_a(['cmd-miss'])).stdout.trim();",
    )
    .await;
    let sink = Arc::new(InMemorySink::new());
    let run = start_prepared(StartParams {
        declaration,
        sink: sink.clone(),
        redactor: Arc::default(),
        transport: Arc::new(ScriptedTransport::new(vec![])),
        run_id,
        tape: ScriptTape {
            recorder: None,
            replay: Some(ReplayTape::load(&seed_tape, OnMiss::GoLive).unwrap()),
        },
        max_parallel: 2,
    })
    .await;
    let (_, signal) = cancel_pair();
    let done = timeout(WAIT, run.run(&script, &signal)).await.unwrap();
    assert!(done.outcome.ok);
    assert_eq!(done.outcome.output, Some(json!("cmd-miss")));
    assert_eq!(count_lines(&spawns), 0);
    assert!(mcp_lifecycle(&sink.snapshot()).is_empty());
    let logged = wait_all_pids_dead(&pid, pids.script(), false, Duration::from_secs(2)).await;
    assert!(logged.is_empty(), "expected zero spawned PIDs: {logged:?}");
    pids.disarm();
}

fn assert_redacted_cached_failure(output: &Value, combined: &Path, sink: &InMemorySink) {
    let rows = output.as_array().expect("two rows");
    assert_eq!(rows.len(), 2);
    for row in rows {
        assert_eq!(row[0], "executor_error");
        let msg = row[1].as_str().expect("error message");
        assert!(!msg.is_empty(), "expected non-empty diagnostic");
        assert!(!msg.contains(INIT_CANARY), "canary leaked: {msg}");
    }
    assert_eq!(
        rows[0][1], rows[1][1],
        "cached init failure must return the same sanitized message to both calls"
    );
    let events = sink.snapshot();
    let crashed = events
        .iter()
        .filter(|e| {
            matches!(
                &e.event,
                Event::McpServerCrashed { server, .. } if server == "fixture"
            )
        })
        .count();
    assert_eq!(crashed, 1, "expected exactly one McpServerCrashed");
    let tape_text = std::fs::read_to_string(combined).unwrap();
    assert!(
        !tape_text.contains(INIT_CANARY),
        "canary in tape: {tape_text}"
    );
    let events_json = serde_json::to_string(&events).unwrap();
    assert!(!events_json.contains(INIT_CANARY), "canary in events");
}

fn init_failure_plan(script: &Path, spawns: &Path, pid: &Path, fail_flag: &Path) -> Value {
    json!({
        "budget": {"max_agent_calls": 4, "max_cmd_calls": 2, "timeout_secs": 30},
        "agents": {"worker": mcp_agent(&["mcp.fixture.*"], 0)},
        "mcp_servers": {
            "fixture": mcp_server_cfg(
                script,
                &[
                    ("FAKE_SPAWN_LOG", spawns),
                    ("FAKE_PID_FILE", pid),
                    ("FAKE_FAIL_IF_FILE", fail_flag),
                ],
                &[("FAKE_ERROR_CANARY", INIT_CANARY)],
            ),
        },
    })
}

#[tokio::test]
async fn deferred_mcp_init_failure_cached_and_redacted_across_subsequent_calls() {
    let dir = tempfile::tempdir().unwrap();
    let mut pids = PidCleanup::new(dir.path());
    let spawns = dir.path().join("spawns.log");
    let pid = pids.watch(dir.path().join("server.pid"));
    let fail_flag = dir.path().join("fail.flag");
    let declaration = init_failure_plan(pids.script(), &spawns, &pid, &fail_flag);
    let spec = PipelineSpec::from_plan_value(declaration.clone(), &[]).unwrap();
    let seed_tape = dir.path().join("seed.ndjson");
    let run_id = new_run_id();
    write_empty_seed(&seed_tape, &spec, &run_id).await;
    std::fs::write(&fail_flag, "1").unwrap();

    let body = r#"
            const out = [];
            for (const prompt of ["first", "second"]) {
                try { await ctx.agent.worker(prompt); out.push(["ok", ""]); }
                catch (err) { out.push([err.kind, err.message]); }
            }
            return out;
        "#;
    let script = vm(dir.path(), &declaration, body).await;
    let redactor = Arc::new(Redactor::default());
    redactor.register(INIT_CANARY);
    let sink = Arc::new(InMemorySink::new());
    let combined = dir.path().join("failed.ndjson");
    let recorder = create_recorder_with_hooks(
        &combined,
        &spec,
        &run_id,
        sink.clone(),
        TapeIoHooks::default(),
    )
    .await;
    let run = start_prepared(StartParams {
        declaration: declaration.clone(),
        sink: sink.clone(),
        redactor,
        transport: Arc::new(ScriptedTransport::new(vec![])),
        run_id,
        tape: ScriptTape {
            recorder: Some(recorder),
            replay: Some(ReplayTape::load(&seed_tape, OnMiss::GoLive).unwrap()),
        },
        max_parallel: 2,
    })
    .await;
    let (_, signal) = cancel_pair();
    let done = timeout(WAIT, run.run(&script, &signal)).await.unwrap();
    assert!(done.outcome.ok, "{done:?}");
    assert_eq!(count_lines(&spawns), 1);

    let output = done.outcome.output.expect("caught failures");
    assert_redacted_cached_failure(&output, &combined, &sink);

    clear_file(&spawns);
    let replay_sink = Arc::new(InMemorySink::new());
    let (replayed, _) = replay_vm(&declaration, &script, &combined, replay_sink, &signal).await;
    assert!(replayed.ok);
    assert_eq!(replayed.output, Some(output));
    assert_eq!(count_lines(&spawns), 0);
    wait_all_pids_dead(&pid, pids.script(), true, Duration::from_secs(2)).await;
    pids.disarm();
}
