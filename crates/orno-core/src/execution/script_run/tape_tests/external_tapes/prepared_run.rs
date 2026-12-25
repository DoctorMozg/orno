//! Shutdown order and interruption of prepared runs.

use super::*;

#[derive(Default)]
struct TraceSink {
    trace: Arc<std::sync::Mutex<Vec<String>>>,
    recorder: std::sync::OnceLock<Arc<TapeRecorder>>,
}

#[async_trait::async_trait]
impl EventSink for TraceSink {
    async fn record(&self, event: Event) {
        if let Some(rec) = self.recorder.get() {
            rec.capture_event(&event);
        }
        let label = match &event {
            Event::RunStarted { .. } => Some("run_started".to_owned()),
            Event::RunFinished { .. } => Some("run_finished".to_owned()),
            Event::NodeFinished { node_id, .. } => Some(format!("node_finished:{node_id}")),
            Event::McpServerStarting { server, .. } if server == "probe" => {
                Some("probe_starting".to_owned())
            },
            Event::McpServerShuttingDown { server, .. } if server == "fixture" => {
                Some("mcp_shutting_down".to_owned())
            },
            Event::McpServerExited { server, .. } if server == "fixture" => {
                Some("mcp_exited".to_owned())
            },
            _ => None,
        };
        if let Some(label) = label {
            self.trace.lock().unwrap().push(label);
        }
    }
}

#[cfg(feature = "mcp")]
async fn start_mock_mcp_server() -> wiremock::MockServer {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, Request, ResponseTemplate};

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/mcp"))
        .respond_with(|req: &Request| {
            let msg: Value = serde_json::from_slice(&req.body).unwrap_or_default();
            match msg["method"].as_str() {
                Some("initialize") => ResponseTemplate::new(200)
                    .insert_header("Mcp-Session-Id", "fixture-sess")
                    .set_body_json(json!({
                        "jsonrpc": "2.0",
                        "id": msg["id"],
                        "result": {
                            "protocolVersion": "2025-11-25",
                            "capabilities": { "tools": {} },
                            "serverInfo": { "name": "fixture", "version": "1" },
                        },
                    })),
                Some("notifications/initialized") => {
                    ResponseTemplate::new(202).insert_header("Mcp-Session-Id", "fixture-sess")
                },
                _ => ResponseTemplate::new(200)
                    .insert_header("Mcp-Session-Id", "fixture-sess")
                    .set_body_json(json!({
                        "jsonrpc": "2.0",
                        "id": msg["id"],
                        "result": { "tools": [] },
                    })),
            }
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/mcp"))
        .respond_with(ResponseTemplate::new(405))
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .and(path("/mcp"))
        .respond_with(ResponseTemplate::new(204))
        .mount(&server)
        .await;
    server
}

fn plan_with_optional_mcp(mcp_uri: Option<String>) -> PipelineSpec {
    let mut plan = spec_json(&budget(1, 30));
    plan["budget"]["max_cmd_calls"] = json!(2);
    if let Some(uri) = mcp_uri {
        plan["agents"]["lens"]["policy"]["max_tool_calls"] = json!(1);
        plan["agents"]["lens"]["allowed_tools"] = json!(["mcp.fixture.*"]);
        plan["mcp_servers"] = json!({
            "fixture": {
                "transport": "http",
                "effect": "read_only",
                "url": format!("{uri}/mcp"),
            }
        });
    }
    PipelineSpec::from_plan_value(plan, &[]).unwrap()
}

async fn prepare_managed_run(
    spec: PipelineSpec,
    sink: Arc<dyn EventSink>,
    tape: ScriptTape,
) -> crate::execution::PreparedRun {
    let prep = RunBuilder::new(spec, sink, Arc::new(Redactor::default()))
        .with_transport(FakeTransport::echo())
        .preflight(&BTreeMap::new())
        .unwrap();
    prep.start(
        RunBindings {
            run_id: ADMISSION_RUN.to_owned(),
            env: BTreeMap::new(),
            clock_ms: 0.0,
            started_at: Instant::now(),
            tape,
        },
        std::future::pending(),
    )
    .await
    .unwrap()
}

fn assert_trace_order(seen: &[String], expected: &[&str]) {
    let mut prev = None;
    for &label in expected {
        let pos = seen
            .iter()
            .position(|x| x == label)
            .unwrap_or_else(|| panic!("{label} missing in {seen:?}"));
        if let Some(p) = prev {
            assert!(p < pos, "expected order {expected:?}, got {seen:?}");
        }
        prev = Some(pos);
    }
}

fn feed_single_echo(
    call: HostCall,
    mut replies: tokio::sync::mpsc::UnboundedReceiver<ExternalReply>,
) -> (
    tokio::sync::mpsc::UnboundedReceiver<ScriptEvent>,
    tokio::task::JoinHandle<()>,
) {
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    events.send(ScriptEvent::Call(call)).unwrap();
    let feeder = tokio::spawn(async move {
        drop(replies.recv().await);
        drop(events.send(ScriptEvent::Finished(Ok(Some(json!("ok"))))));
    });
    (incoming, feeder)
}

#[tokio::test]
async fn before_terminal_precedes_mcp_drain_and_run_finished() {
    #[cfg(feature = "mcp")]
    let server = start_mock_mcp_server().await;
    #[cfg(feature = "mcp")]
    let spec = plan_with_optional_mcp(Some(server.uri()));
    #[cfg(not(feature = "mcp"))]
    let spec = plan_with_optional_mcp(None);

    let sink = Arc::new(TraceSink::default());
    let prepared = prepare_managed_run(spec, sink.clone(), ScriptTape::default()).await;
    let (r_tx, r_rx) = tokio::sync::mpsc::unbounded_channel();
    let (incoming, feeder) = feed_single_echo(external_cmd_call(1, 1, "hi", r_tx), r_rx);
    let (_h, cancel) = cancel_pair();
    let trace = sink.trace.clone();
    let completion = prepared
        .run_with_drain(
            &cancel,
            ManagedHooks {
                before_run_started: || Ok(()),
                start: |_| Ok(ScriptRun::external(incoming)),
                stop: || {},
                before_terminal: move || async move {
                    trace.lock().unwrap().push("before_terminal".to_owned());
                },
            },
        )
        .await;
    feeder.await.unwrap();
    assert!(
        completion.started && completion.outcome.ok,
        "{completion:?}"
    );

    let seen = sink.trace.lock().unwrap().clone();
    #[cfg(feature = "mcp")]
    let expected = [
        "node_finished:echo#1",
        "before_terminal",
        "mcp_shutting_down",
        "run_finished",
    ];
    #[cfg(not(feature = "mcp"))]
    let expected = ["node_finished:echo#1", "before_terminal", "run_finished"];
    assert_trace_order(&seen, &expected);
}

#[tokio::test]
async fn error_before_run_started_drains_mcp_without_interrupt_stage() {
    let dir = tmp();
    let tape_path = dir.path().join("startup-err.ndjson");
    let recorder = TapeRecorder::create_external(&tape_path, ext_header(None))
        .await
        .unwrap();
    #[cfg(feature = "mcp")]
    let server = start_mock_mcp_server().await;
    #[cfg(feature = "mcp")]
    let spec = plan_with_optional_mcp(Some(server.uri()));
    #[cfg(not(feature = "mcp"))]
    let spec = plan_with_optional_mcp(None);

    let sink = Arc::new(TraceSink::default());
    drop(sink.recorder.set(recorder.clone()));
    let tape = ScriptTape {
        recorder: Some(recorder),
        replay: None,
    };
    let prepared = prepare_managed_run(spec, sink.clone(), tape).await;
    let (_h, cancel) = cancel_pair();
    let completion = prepared
        .run_with_drain(
            &cancel,
            ManagedHooks {
                before_run_started: || Err(ScriptError::Engine("stdout closed".to_owned())),
                start: |_| panic!("start must not run after before_run_started error"),
                stop: || {},
                before_terminal: || async {},
            },
        )
        .await;

    assert!(!completion.started && completion.interrupt_stage.is_none());
    assert!(matches!(
        completion.outcome.error,
        Some(RunFailure::Internal { ref message }) if message.contains("stdout closed")
    ));
    let seen = sink.trace.lock().unwrap().clone();
    assert!(!seen.iter().any(|x| x == "run_started"), "{seen:?}");
    #[cfg(feature = "mcp")]
    assert!(seen.iter().any(|x| x == "mcp_shutting_down"), "{seen:?}");
    let rows = entries(&tape_path);
    assert!(rows.iter().any(|r| {
        r["type"] == "interrupted" && r["stage"] == "before_script" && r["run_started"] == false
    }));
}

fn write_single_echo_drain_tape(dir: &Path, hash: &str) -> PathBuf {
    let resolved = json!({
        "resolved": {
            "stdout": "hi\n", "stderr": "", "exit_code": 0,
            "signal": null, "timed_out": false, "ok": true,
        }
    });
    write_json_tape(
        dir,
        "replay-order.ndjson",
        &[
            synthetic_simple_call("echo#1", hash, resolved, None, Some(vec![0, 1])),
            drain_line(2),
        ],
    )
}

#[tokio::test]
async fn run_replay_with_keeps_before_terminal_before_drain() {
    let dir = tmp();
    let sink = Arc::new(TraceSink::default());
    let (runner, mut inputs) = two_agent_runner(
        two_agent_budget_plan(100, 30),
        sink.clone(),
        Arc::new(AdmissionExecutor::default()),
        Arc::default(),
    );
    let (r_tx, r_rx) = tokio::sync::mpsc::unbounded_channel();
    let call = external_cmd_call(1, 1, "hi", r_tx);
    let (hash, _) = hashes_for_call(&runner, &inputs, &call);
    let path = write_single_echo_drain_tape(dir.path(), &hash);
    inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).unwrap());
    let (incoming, feeder) = feed_single_echo(call, r_rx);
    let (_h, cancel) = cancel_pair();
    let (t_start, t_term) = (sink.trace.clone(), sink.trace.clone());
    let (outcome, _) = runner
        .run_replay_with(
            inputs,
            &cancel,
            ReplayHooks {
                before_run_started: move || {
                    t_start
                        .lock()
                        .unwrap()
                        .push("before_run_started".to_owned());
                    Ok(())
                },
                start: |_| Ok(ScriptRun::external(incoming)),
                before_terminal: move || async move {
                    t_term.lock().unwrap().push("before_terminal".to_owned());
                },
            },
        )
        .await;
    feeder.await.unwrap();
    assert!(outcome.ok, "{outcome:?}");

    let seen = sink.trace.lock().unwrap().clone();
    let expected = [
        "before_run_started",
        "run_started",
        "node_finished:echo#1",
        "before_terminal",
        "probe_starting",
        "run_finished",
    ];
    assert_trace_order(&seen, &expected);
}

fn assert_before_script_drained_and_recorded(sink: &TraceSink, tape_path: &Path) {
    let seen = sink.trace.lock().unwrap().clone();
    assert!(!seen.iter().any(|x| x == "run_started"), "{seen:?}");
    #[cfg(feature = "mcp")]
    assert!(seen.iter().any(|x| x == "mcp_shutting_down"), "{seen:?}");
    let rows = entries(tape_path);
    assert!(
        rows.iter().any(|r| {
            r["type"] == "interrupted" && r["stage"] == "before_script" && r["run_started"] == false
        }),
        "{rows:?}"
    );
}

#[tokio::test]
async fn precancelled_run_with_drain_skips_hooks_and_records_before_script() {
    let dir = tmp();
    let tape_path = dir.path().join("precancelled.ndjson");
    let recorder = TapeRecorder::create_external(&tape_path, ext_header(None))
        .await
        .unwrap();
    #[cfg(feature = "mcp")]
    let server = start_mock_mcp_server().await;
    #[cfg(feature = "mcp")]
    let spec = plan_with_optional_mcp(Some(server.uri()));
    #[cfg(not(feature = "mcp"))]
    let spec = plan_with_optional_mcp(None);

    let sink = Arc::new(TraceSink::default());
    drop(sink.recorder.set(recorder.clone()));
    let tape = ScriptTape {
        recorder: Some(recorder),
        replay: None,
    };
    let prepared = prepare_managed_run(spec, sink.clone(), tape).await;
    let (handle, cancel) = cancel_pair();
    handle.cancel();
    let completion = prepared
        .run_with_drain(
            &cancel,
            ManagedHooks {
                before_run_started: || panic!("before_run_started must not run when pre-cancelled"),
                start: |_| panic!("start must not run when pre-cancelled"),
                stop: || {},
                before_terminal: || async {},
            },
        )
        .await;

    assert!(!completion.started, "{completion:?}");
    assert_eq!(
        completion.interrupt_stage,
        Some(InterruptStage::BeforeScript)
    );
    assert_before_script_drained_and_recorded(&sink, &tape_path);
}

#[tokio::test]
async fn shutdown_interrupted_drains_mcp_and_finalizes_before_script() {
    let dir = tmp();
    let tape_path = dir.path().join("shutdown-interrupted.ndjson");
    let recorder = TapeRecorder::create_external(&tape_path, ext_header(None))
        .await
        .unwrap();
    #[cfg(feature = "mcp")]
    let server = start_mock_mcp_server().await;
    #[cfg(feature = "mcp")]
    let spec = plan_with_optional_mcp(Some(server.uri()));
    #[cfg(not(feature = "mcp"))]
    let spec = plan_with_optional_mcp(None);

    let sink = Arc::new(TraceSink::default());
    drop(sink.recorder.set(recorder.clone()));
    let tape = ScriptTape {
        recorder: Some(recorder),
        replay: None,
    };
    let prepared = prepare_managed_run(spec, sink.clone(), tape).await;
    prepared
        .shutdown_interrupted(InterruptStage::BeforeScript)
        .await
        .unwrap();

    assert_before_script_drained_and_recorded(&sink, &tape_path);
}

struct NotifyOnStartSink {
    started: Arc<Notify>,
}

#[async_trait::async_trait]
impl EventSink for NotifyOnStartSink {
    async fn record(&self, event: Event) {
        if matches!(event, Event::RunStarted { .. }) {
            self.started.notify_one();
        }
    }
}

#[tokio::test]
async fn external_host_cancel_records_during_script() {
    let dir = tmp();
    let path = dir.path().join("ext-cancelled.ndjson");
    let recorder = TapeRecorder::create_external(&path, ext_header(None))
        .await
        .unwrap();
    let sink = Arc::new(CapturingSink {
        inner: Arc::new(InMemorySink::new()),
        recorder: recorder.clone(),
    });
    let tape = ScriptTape {
        recorder: Some(recorder),
        replay: None,
    };
    let prepared = prepare_managed_run(plan_with_optional_mcp(None), sink, tape).await;
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    events
        .send(ScriptEvent::Finished(Err(ScriptError::Cancelled)))
        .unwrap();
    let (_h, cancel) = cancel_pair();
    let completion = prepared
        .run_with_drain(
            &cancel,
            ManagedHooks {
                before_run_started: || Ok(()),
                start: |_| Ok(ScriptRun::external(incoming)),
                stop: || {},
                before_terminal: || async {},
            },
        )
        .await;

    assert_eq!(
        completion.interrupt_stage,
        Some(InterruptStage::DuringScript)
    );
    assert!(!completion.outcome.ok && completion.outcome.error.is_none());
    assert!(
        completion
            .outcome
            .failed_nodes
            .iter()
            .any(|n| n == "<interrupted>")
    );
    let rows = entries(&path);
    assert!(rows.iter().any(|r| {
        r["type"] == "interrupted" && r["stage"] == "during_script" && r["run_started"] == true
    }));
}

#[tokio::test]
async fn vm_cancel_stays_internal() {
    let dir = tmp();
    let path = dir.path().join("vm-cancelled.ndjson");
    let fixture = script(&spec_json(&budget(1, 30)), "await new Promise(() => {});");
    let started = Arc::new(Notify::new());
    let notify_sink = Arc::new(NotifyOnStartSink {
        started: started.clone(),
    });
    let recorder = TapeRecorder::create(&path, ext_header(None), notify_sink)
        .await
        .unwrap();
    let prepared = prepare_managed_run(
        fixture.spec.clone(),
        recorder.clone(),
        ScriptTape {
            recorder: Some(recorder),
            replay: None,
        },
    )
    .await;
    let (_h, cancel) = cancel_pair();
    let (completion, ()) = tokio::time::timeout(SETTLE, async {
        tokio::join!(
            prepared.run_with_drain(
                &cancel,
                ManagedHooks {
                    before_run_started: || Ok(()),
                    start: |params| fixture.vm.run(params),
                    stop: || {},
                    before_terminal: || async {},
                },
            ),
            async {
                started.notified().await;
                fixture.vm.cancel();
            }
        )
    })
    .await
    .expect("vm cancel settles");

    assert!(completion.interrupt_stage.is_none(), "{completion:?}");
    assert!(matches!(
        completion.outcome.error,
        Some(RunFailure::Internal { ref message }) if message.contains("script was cancelled")
    ));
    let rows = entries(&path);
    assert!(!rows.iter().any(|r| r["type"] == "interrupted"), "{rows:?}");
}
