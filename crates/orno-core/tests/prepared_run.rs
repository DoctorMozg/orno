#![cfg(feature = "script")]

use std::collections::BTreeMap;
use std::future::pending;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use orno_core::agent::cancel_pair;
use orno_core::error::ToolError;
use orno_core::events::{Event, EventSink, InMemorySink, Redactor, Usage};
use orno_core::execution::{RunBindings, RunBuilder, ScriptTape, new_run_id};
use orno_core::llm::{LlmResponse, OrnoChatToolCall, ProviderDescriptor, ScriptedTransport};
use orno_core::pipeline::{PipelineSpec, ValidationOptions};
use orno_core::script::{ScriptLimits, ScriptVm};
use orno_core::tool::{ToolEffect, ToolHandler, ToolInvocation};
use serde_json::{Value, json};
use tokio::time::Instant;

fn agent(provider: &str, allowed_tools: &[&str]) -> Value {
    json!({
        "provider": provider, "model": "fixture", "allowed_tools": allowed_tools,
        "policy": {"max_iterations": 2, "max_total_tokens": 1000, "max_tool_calls": 1,
                   "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false},
        "price": {"input_usd_per_mtok": 1, "output_usd_per_mtok": 1},
    })
}

fn plan(agent: &Value) -> Value {
    json!({"budget": {"max_agent_calls": 1, "timeout_secs": 30}, "agents": {"worker": agent}})
}

async fn vm(dir: &Path, plan: &Value, run: &str) -> ScriptVm {
    let path = dir.join("pipeline.js");
    std::fs::write(
        &path,
        format!("export function plan() {{ return {plan}; }}\nexport async function run(ctx) {{ {run} }}"),
    ).expect("write script");
    let vm = ScriptVm::load_async(&path, &ScriptLimits::default())
        .await
        .expect("load script");
    assert_eq!(
        vm.plan_async(BTreeMap::new()).await.expect("evaluate plan"),
        *plan
    );
    vm
}

fn bindings(run_id: String, tape: ScriptTape) -> RunBindings {
    RunBindings {
        run_id,
        env: BTreeMap::new(),
        clock_ms: 0.0,
        started_at: Instant::now(),
        tape,
    }
}

fn paid_reply() -> LlmResponse {
    let mut response = LlmResponse::text("prepared reply");
    response.usage = Some(Usage {
        input_tokens: 4,
        output_tokens: 3,
        total_tokens: 7,
        ..Usage::default()
    });
    response
}

#[derive(Default)]
struct LocalTool(AtomicUsize);

#[async_trait]
impl ToolHandler for LocalTool {
    fn name(&self) -> &'static str {
        "Lookup"
    }
    fn description(&self) -> &'static str {
        "Return the fixture description"
    }
    fn schema(&self) -> Value {
        json!({"type": "object"})
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }
    async fn invoke(&self, _: ToolInvocation<'_>, _: Value) -> Result<String, ToolError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok("lookup result".to_owned())
    }
}

#[tokio::test]
async fn prepared_run_uses_custom_provider_and_registered_tool() {
    let tool = Arc::new(LocalTool::default());
    let provider = ProviderDescriptor::custom("local-fixture");
    let declaration = plan(&agent("local-fixture", &["Lookup"]));
    let spec = PipelineSpec::from_plan_value_with(
        declaration.clone(),
        &[],
        &ValidationOptions::default()
            .with_provider(provider.clone())
            .with_tool(tool.descriptor()),
    )
    .expect("valid custom plan");
    let dir = tempfile::tempdir().unwrap();
    let vm = vm(
        dir.path(),
        &declaration,
        "return (await ctx.agent.worker('hello')).text;",
    )
    .await;
    let sink = Arc::new(InMemorySink::new());
    let transport = ScriptedTransport::new(vec![
        LlmResponse::tool_calls(vec![OrnoChatToolCall {
            call_id: "lookup".to_owned(),
            fn_name: "Lookup".to_owned(),
            fn_arguments: json!({}),
        }]),
        paid_reply(),
    ]);
    let run = RunBuilder::new(spec, sink.clone(), Arc::new(Redactor::default()))
        .with_provider(provider)
        .with_tool(tool.clone())
        .with_transport(Arc::new(transport))
        .preflight(&BTreeMap::new())
        .expect("prepare with custom capabilities")
        .start(bindings(new_run_id(), ScriptTape::default()), pending())
        .await
        .expect("start");
    let (_, signal) = cancel_pair();
    let result = run.run(&vm, &signal).await;
    assert!(result.outcome.ok);
    assert_eq!(result.outcome.output, Some(json!("prepared reply")));
    assert_eq!(tool.0.load(Ordering::Relaxed), 1);
    assert!(matches!(&sink.snapshot().last().unwrap().event,
        Event::RunFinished { usage, .. } if usage.total_tokens == 7));
}

#[test]
fn invalid_resolved_endpoint_refuses_preflight_before_effects() {
    let mut config = agent("openai", &[]);
    config["headers"] = json!({"X-Fixture": {"$secret": "TEST_BAD_HEADER"}});
    let spec =
        PipelineSpec::from_plan_value(plan(&config), &["TEST_BAD_HEADER".to_owned()]).unwrap();
    let sink = Arc::new(InMemorySink::new());
    let values = BTreeMap::from([("TEST_BAD_HEADER".to_owned(), "before\nafter".to_owned())]);
    let result =
        RunBuilder::new(spec, sink.clone(), Arc::new(Redactor::default())).preflight(&values);
    let Err(error) = result else {
        panic!("preflight accepted a multiline HTTP header")
    };
    assert!(error.to_string().contains("not valid in an HTTP header"));
    assert!(sink.snapshot().is_empty());
}

#[cfg(all(unix, feature = "mcp"))]
mod managed {
    use std::io;
    use std::path::PathBuf;
    use std::process::Command;
    use std::sync::Mutex;
    use std::sync::mpsc;

    use orno_core::execution::{
        InterruptStage, OnMiss, ReplayTape, ScriptRef, TAPE_FORMAT_VERSION, TapeHeader,
        TapeIoHooks, TapePhase, TapeRecorder,
    };
    use tokio::sync::{Notify, oneshot};
    use tokio::time::timeout;

    use super::*;

    const STEP: Duration = Duration::from_secs(4);
    const CANARY: &str = "fixture-only-sync-canary";
    const SERVER: &str = r#"
import json, sys
for line in sys.stdin:
    msg = json.loads(line)
    if msg["method"] == "initialize":
        result = {"protocolVersion":"2024-11-05","capabilities":{"tools":{}},
                  "serverInfo":{"name":"fixture","version":"1"}}
    elif msg["method"] == "tools/list":
        result = {"tools":[]}
    else:
        continue
    print(json.dumps({"jsonrpc":"2.0","id":msg["id"],"result":result}), flush=True)
"#;

    #[derive(Default)]
    struct DrainGate {
        events: InMemorySink,
        entered: Notify,
        release: Notify,
    }

    #[async_trait]
    impl EventSink for DrainGate {
        async fn record(&self, event: Event) {
            let hold = matches!(event, Event::McpServerShuttingDown { .. });
            self.events.record(event).await;
            if hold {
                self.entered.notify_one();
                self.release.notified().await;
            }
        }
    }

    fn git(repo: &Path, args: &[&str]) {
        let run = Command::new("git")
            .current_dir(repo)
            .args([
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.test",
                "-c",
                "commit.gpgsign=false",
                "-c",
                "core.hooksPath=/dev/null",
            ])
            .args(args)
            .output()
            .expect("run fixture Git");
        assert!(run.status.success(), "{args:?}: {run:?}");
    }

    fn worktree_before_terminal(sink: &InMemorySink) -> PathBuf {
        let events = sink.snapshot();
        let mut path = None;
        for envelope in events {
            match envelope.event {
                Event::WorktreeCreated { path: created, .. } => path = Some(PathBuf::from(created)),
                Event::RunFinished { .. } => panic!("terminal event overtook the managed drain"),
                _ => {},
            }
        }
        let path = path.expect("worktree was created");
        assert!(
            path.is_dir(),
            "worktree disappeared early: {}",
            path.display()
        );
        path
    }

    #[derive(Clone, Copy)]
    enum Interruption {
        None,
        Drain,
        Sync,
    }

    #[tokio::test]
    async fn managed_recording_commits_at_drain_then_cleans_and_flushes_before_terminal() {
        for (interrupt, fail_sync) in [
            (Interruption::None, false),
            (Interruption::Drain, false),
            (Interruption::Drain, true),
            (Interruption::Sync, false),
            (Interruption::None, true),
        ] {
            Box::pin(check_managed_recording(interrupt, fail_sync)).await;
        }
    }

    #[tokio::test]
    async fn cancellation_during_drain_after_failed_dispatch_stays_before_script() {
        let fixture = managed_fixture(TapeIoHooks::default()).await;
        let (cancel, signal) = cancel_pair();
        let mut completion = Box::pin(fixture.run.run_with(
            |_| Err(orno_core::error::ScriptError::VmUnavailable),
            &signal,
            || {},
        ));
        tokio::select! {
            result = &mut completion => panic!("completed before the managed drain: {result:?}"),
            reached = timeout(STEP, fixture.sink.entered.notified()) => reached.unwrap(),
        }
        cancel.cancel();
        fixture.sink.release.notify_one();
        let completion = timeout(STEP, completion).await.unwrap();
        assert_eq!(
            completion.interrupt_stage,
            Some(InterruptStage::BeforeScript)
        );
        assert_eq!(completion.outcome.failed_nodes, ["<interrupted>"]);
        let tape = ReplayTape::load(&fixture.tape, OnMiss::Fail).unwrap();
        assert_eq!(tape.interrupt_stage(), completion.interrupt_stage);
        assert_eq!(tape.interrupted_run_started(), Some(true));
        assert_eq!(tape.unused(), 0);
    }

    struct SyncGate {
        entered: oneshot::Receiver<()>,
        release: mpsc::Sender<()>,
    }

    fn terminal_sync_gate(fail_sync: bool) -> (SyncGate, TapeIoHooks) {
        let (enter, entered) = oneshot::channel();
        let (release, held) = mpsc::channel();
        let enter = Mutex::new(Some(enter));
        let held = Mutex::new(held);
        let hooks = TapeIoHooks {
            before_sync: Some(Arc::new(move || {
                let sender = enter.lock().unwrap().take().expect("one terminal sync");
                sender.send(()).expect("sync observer");
                held.lock()
                    .unwrap()
                    .recv_timeout(STEP)
                    .map_err(io::Error::other)?;
                if fail_sync {
                    return Err(io::Error::other(format!(
                        "terminal sync failed for {CANARY}"
                    )));
                }
                Ok(())
            })),
            ..TapeIoHooks::default()
        };
        (SyncGate { entered, release }, hooks)
    }

    struct Fixture {
        vm: ScriptVm,
        run: orno_core::execution::PreparedRun,
        sink: Arc<DrainGate>,
        tape: PathBuf,
        _dir: tempfile::TempDir,
    }

    #[expect(
        clippy::too_many_lines,
        reason = "fixture provisions Git, the VM, the MCP server and tape"
    )]
    async fn managed_fixture(hooks: TapeIoHooks) -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "--quiet"]);
        git(
            dir.path(),
            &["commit", "--quiet", "--allow-empty", "-m", "Fixture"],
        );
        let mut declaration = plan(&agent("openai", &["mcp.fixture.*"]));
        declaration["git"] = json!({"repo": ".", "max_worktrees": 1});
        declaration["mcp_servers"] = json!({
            "fixture": {"transport":"stdio", "command":["python3","-c",SERVER], "effect":"read_only"},
        });
        let vm = vm(
            dir.path(),
            &declaration,
            r#"
            await ctx.worktree.create({name: "candidate"});
            return (await ctx.agent.worker("hello")).text;
        "#,
        )
        .await;
        let spec = PipelineSpec::from_plan_value(declaration, &[]).unwrap();
        let sink = Arc::new(DrainGate::default());
        let redactor = Arc::new(Redactor::default());
        redactor.register(CANARY);
        let preparation = RunBuilder::new(spec, sink.clone(), redactor)
            .with_base_dir(dir.path())
            .with_transport(Arc::new(ScriptedTransport::new(vec![paid_reply()])))
            .preflight(&BTreeMap::new())
            .unwrap();
        let run_id = new_run_id();
        let tape = dir.path().join("managed.ndjson");
        let recorder = TapeRecorder::create_with_hooks(
            &tape,
            TapeHeader {
                format_version: TAPE_FORMAT_VERSION,
                script: ScriptRef {
                    path: "pipeline.js".to_owned(),
                    blake3: vm.entry_blake3().to_owned(),
                },
                run_id: run_id.clone(),
                clock_ms: 0.0,
                env: BTreeMap::new(),
                policy_digest: None,
            },
            sink.clone(),
            hooks,
        )
        .await
        .unwrap();
        let run = preparation
            .start(
                bindings(
                    run_id,
                    ScriptTape {
                        recorder: Some(recorder),
                        replay: None,
                    },
                ),
                pending(),
            )
            .await
            .unwrap();
        Fixture {
            vm,
            run,
            sink,
            tape,
            _dir: dir,
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "assertions follow the drain, cleanup and durable sync boundaries"
    )]
    async fn check_managed_recording(interrupt: Interruption, fail_sync: bool) {
        let (gate, hooks) = terminal_sync_gate(fail_sync);
        let fixture = managed_fixture(hooks).await;
        let (cancel, signal) = cancel_pair();
        let mut result = std::pin::pin!(fixture.run.run(&fixture.vm, &signal));
        tokio::select! {
            result = &mut result => panic!("finished before drain: {result:?}"),
            reached = timeout(STEP, fixture.sink.entered.notified()) => reached.unwrap(),
        }
        let path = worktree_before_terminal(&fixture.sink.events);
        let interrupted = matches!(interrupt, Interruption::Drain);
        if interrupted {
            cancel.cancel();
        }
        fixture.sink.release.notify_one();
        tokio::select! {
            result = &mut result => panic!("finished before durable sync: {result:?}"),
            reached = timeout(STEP, gate.entered) => reached.unwrap().unwrap(),
        }
        if matches!(interrupt, Interruption::Sync) {
            cancel.cancel();
        }
        let tape = ReplayTape::load(&fixture.tape, OnMiss::Fail).expect("read page-cache tape");
        assert_eq!(
            tape.interrupt_stage(),
            interrupted.then_some(InterruptStage::AfterScript)
        );
        assert_eq!(tape.interrupted_run_started(), interrupted.then_some(true));
        assert_eq!(tape.run_events(TapePhase::Drain).count(), 2);
        assert_eq!(path.exists(), interrupted);
        assert!(
            fixture
                .sink
                .events
                .snapshot()
                .iter()
                .all(|event| !matches!(event.event, Event::RunFinished { .. }))
        );

        gate.release.send(()).unwrap();
        let completion = timeout(STEP, result).await.unwrap();
        assert_eq!(completion.outcome.ok, !interrupted && !fail_sync);
        assert_eq!(completion.interrupt_stage, tape.interrupt_stage());
        assert_eq!(completion.recording_error.is_some(), fail_sync);
        if let Some(error) = completion.recording_error {
            assert!(error.to_string().contains("terminal sync failed"));
            assert!(!error.to_string().contains(CANARY));
        }
        let events = fixture.sink.events.snapshot();
        assert!(matches!(
            &events[events.len() - 2].event,
            Event::McpServerExited { .. }
        ));
        let terminals: Vec<_> = events
            .iter()
            .filter_map(|item| {
                if let Event::RunFinished {
                    ok,
                    error,
                    output,
                    failed_nodes,
                    kept_worktrees,
                    usage,
                    ..
                } = &item.event
                {
                    Some((ok, error, output, failed_nodes, kept_worktrees, usage))
                } else {
                    None
                }
            })
            .collect();
        let [(ok, error, output, failed, kept, usage)] = terminals.as_slice() else {
            panic!("{events:?}")
        };
        assert_eq!(**ok, !interrupted && !fail_sync);
        assert_eq!(usage.total_tokens, 7);
        assert_eq!(usage.cost_usd, Some(0.000_007));
        assert_eq!(output.is_none(), interrupted || fail_sync);
        assert_eq!(error.is_some(), fail_sync && !interrupted);
        if interrupted {
            assert_eq!(*failed, &["<interrupted>"]);
            assert_eq!(*kept, &[path.display().to_string()]);
        } else {
            assert!(kept.is_empty());
        }
    }
}
