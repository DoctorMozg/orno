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

#[derive(Default)]
struct DispatchSink {
    events: InMemorySink,
    start_delay: Duration,
    on_node: Option<Box<dyn Fn() + Send + Sync>>,
}

#[async_trait]
impl EventSink for DispatchSink {
    async fn record(&self, event: Event) {
        let run_started = matches!(event, Event::RunStarted { .. });
        let node_started = matches!(event, Event::NodeStarted { .. });
        self.events.record(event).await;
        if run_started && !self.start_delay.is_zero() {
            tokio::time::sleep(self.start_delay).await;
        }
        if node_started && let Some(hook) = &self.on_node {
            hook();
        }
    }
}

#[tokio::test]
async fn expired_prepared_run_does_not_dispatch_external_script() {
    use orno_core::events::{BudgetKind, RunFailure};

    let mut declaration = plan(&agent("openai", &[]));
    declaration["budget"]["timeout_secs"] = json!(1);
    let spec = PipelineSpec::from_plan_value(declaration, &[]).unwrap();
    let sink = Arc::new(DispatchSink {
        start_delay: Duration::from_millis(1100),
        ..DispatchSink::default()
    });
    let run = RunBuilder::new(spec, sink.clone(), Arc::default())
        .preflight(&BTreeMap::new())
        .unwrap()
        .start(bindings(new_run_id(), ScriptTape::default()), pending())
        .await
        .unwrap();
    let (_, signal) = cancel_pair();
    let result = run
        .run_with(
            |_| panic!("external callback was invoked with an expired budget"),
            &signal,
            || {},
        )
        .await;
    assert!(matches!(
        result.outcome.error,
        Some(RunFailure::BudgetExceeded {
            budget_kind: BudgetKind::WallClock
        })
    ));
}

#[cfg(unix)]
#[tokio::test]
async fn cancelling_at_node_start_prevents_executor_dispatch() {
    use orno_core::events::NodeFailure;

    let (cancel, signal) = cancel_pair();
    let sink = Arc::new(DispatchSink {
        on_node: Some(Box::new(move || cancel.cancel())),
        ..DispatchSink::default()
    });
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("dispatched");
    let mut declaration = plan(&agent("openai", &[]));
    declaration["commands"] = json!({"local": {"argv": ["touch", marker]}});
    let script = vm(dir.path(), &declaration, "await ctx.cmd.local();").await;
    let spec = PipelineSpec::from_plan_value(declaration, &[]).unwrap();
    let run = RunBuilder::new(spec, sink.clone(), Arc::default())
        .preflight(&BTreeMap::new())
        .unwrap()
        .start(bindings(new_run_id(), ScriptTape::default()), pending())
        .await
        .unwrap();
    let outcome = run.run(&script, &signal).await.outcome;
    assert_eq!(outcome.failed_nodes, ["local#1", "<interrupted>"]);
    assert!(!marker.exists());
    let events = sink.events.snapshot();
    assert!(matches!(&events[1].event, Event::NodeStarted { node_id, .. } if node_id == "local#1"));
    assert!(matches!(&events[2].event, Event::NodeFinished {
        node_id, failure: Some(NodeFailure::Cancelled { .. }), ..
    } if node_id == "local#1"));
}

#[cfg(all(unix, feature = "mcp"))]
mod managed {
    use std::ffi::OsStr;
    use std::io;
    use std::path::PathBuf;
    use std::process::Command;
    use std::sync::Mutex;
    use std::sync::mpsc;

    #[cfg(feature = "sandbox")]
    use orno_core::execution::RunPreparation;
    use orno_core::execution::{
        InterruptStage, OnMiss, PreparedRun, ReplayTape, ScriptRef, TAPE_FORMAT_VERSION,
        TapeHeader, TapeHost, TapeIoHooks, TapePhase, TapeRecorder,
    };
    use tokio::sync::{Notify, oneshot};
    use tokio::time::timeout;

    use super::*;

    #[tokio::test]
    async fn prepared_run_refuses_strict_replay_before_mcp_startup() {
        use orno_core::execution::RunPreparationError;

        let dir = tempfile::tempdir().unwrap();
        let mut declaration = plan(&agent("openai", &["mcp.fixture.*"]));
        declaration["mcp_servers"] = json!({
            "fixture": {"transport":"stdio", "command":["false"], "effect":"read_only"},
        });
        let sink = Arc::new(InMemorySink::new());
        let run_id = new_run_id();
        let tape = dir.path().join("offline.ndjson");
        TapeRecorder::create(
            &tape,
            TapeHeader {
                format_version: TAPE_FORMAT_VERSION,
                host: TapeHost::Cli,
                workflow: None,
                script: Some(ScriptRef {
                    path: "pipeline.js".into(),
                    blake3: "fixture".into(),
                }),
                run_id: run_id.clone(),
                clock_ms: 0.0,
                env: BTreeMap::new(),
                policy_digest: None,
                refused: None,
            },
            sink.clone(),
        )
        .await
        .unwrap()
        .finish()
        .await
        .unwrap();
        let spec = PipelineSpec::from_plan_value(declaration, &[]).unwrap();
        let result = RunBuilder::new(spec, sink.clone(), Arc::default())
            .preflight(&BTreeMap::new())
            .unwrap()
            .start(
                bindings(
                    run_id,
                    ScriptTape {
                        recorder: None,
                        replay: Some(ReplayTape::load(&tape, OnMiss::Fail).unwrap()),
                    },
                ),
                pending(),
            )
            .await;
        assert!(matches!(result, Err(RunPreparationError::Setup { message })
            if message.contains("ScriptRunner::run_replay")));
        assert!(sink.snapshot().is_empty());
    }

    struct NoReplySink {
        events: InMemorySink,
        entered: Notify,
        release: Notify,
    }

    #[async_trait]
    impl EventSink for NoReplySink {
        async fn record(&self, event: Event) {
            if matches!(&event, Event::NodeFinished { node_id, .. } if node_id == "local#1") {
                self.entered.notify_one();
                self.release.notified().await;
            }
            self.events.record(event).await;
        }
    }

    fn publish_terminal(candidate: orno_core::script::ExternalSettlement, sink: &InMemorySink) {
        use std::future::Future;
        use std::task::{Context, Waker};

        use orno_core::script::SettlementDisposition;

        let disposition = SettlementDisposition::Original;
        assert!(
            candidate
                .commit(|candidate| {
                    let event = candidate.node_finished(disposition);
                    let mut publish = std::pin::pin!(sink.record(event));
                    assert!(
                        publish
                            .as_mut()
                            .poll(&mut Context::from_waker(Waker::noop()))
                            .is_ready()
                    );
                    Ok::<_, std::convert::Infallible>(disposition)
                })
                .unwrap()
        );
    }

    fn send_settlement_calls(
        calls: &tokio::sync::mpsc::UnboundedSender<orno_core::script::ScriptEvent>,
        publish: &tokio::sync::mpsc::UnboundedSender<orno_core::script::ExternalSettlement>,
    ) {
        use orno_core::events::CallMetadata;
        use orno_core::script::{CallRequest, HostCall, HostKind, ScriptEvent};

        for seq in [1, 2] {
            let request = CallRequest {
                kind: HostKind::Cmd,
                name: "local".into(),
                seq,
                payload: json!({"args": []}),
                metadata: CallMetadata::default(),
            };
            let call = HostCall::external_with_settlement(
                u64::from(seq).try_into().unwrap(),
                request,
                publish.clone(),
            )
            .unwrap();
            calls.send(ScriptEvent::Call(call)).unwrap();
        }
    }

    async fn prepare_settlement_run() -> (PreparedRun, Arc<NoReplySink>) {
        let mut declaration = plan(&agent("openai", &[]));
        declaration["commands"] = json!({"local": {"argv": ["false"]}});
        let spec = PipelineSpec::from_plan_value(declaration, &[]).unwrap();
        let sink = Arc::new(NoReplySink {
            events: InMemorySink::new(),
            entered: Notify::new(),
            release: Notify::new(),
        });
        let run = RunBuilder::new(spec, sink.clone(), Arc::default())
            .preflight(&BTreeMap::new())
            .unwrap()
            .start(bindings(new_run_id(), ScriptTape::default()), pending())
            .await
            .unwrap();
        (run, sink)
    }

    #[tokio::test]
    async fn managed_failures_follow_terminal_publication_order() {
        use std::future::{Future, poll_fn};
        use std::task::Poll;

        use orno_core::script::{ScriptEvent, ScriptRun};
        use tokio::sync::mpsc::unbounded_channel;

        let (run, sink) = prepare_settlement_run().await;
        let (calls, events) = unbounded_channel();
        let (publish, mut settlements) = unbounded_channel();
        let (_, signal) = cancel_pair();
        let mut completion =
            std::pin::pin!(run.run_with(|_| Ok(ScriptRun::external(events)), &signal, || {}));
        send_settlement_calls(&calls, &publish);
        let mut candidates = Vec::new();
        while candidates.len() < 2 {
            tokio::select! {
                result = &mut completion => panic!("run ended before settlement: {result:?}"),
                candidate = timeout(STEP, settlements.recv()) => candidates.push(candidate.unwrap().unwrap()),
            }
        }
        candidates.sort_by(|a, b| a.node_id().cmp(b.node_id()));
        let admitted = candidates.pop().unwrap();
        drop(candidates);
        assert!(
            poll_fn(|cx| Poll::Ready(completion.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        publish_terminal(admitted, &sink.events);
        sink.release.notify_one();
        calls.send(ScriptEvent::Finished(Ok(None))).unwrap();
        let result = timeout(STEP, completion).await.unwrap();
        let mut published = Vec::new();
        for envelope in sink.events.snapshot() {
            match envelope.event {
                Event::NodeFinished {
                    node_id, ok: false, ..
                } => published.push(node_id),
                Event::RunFinished { failed_nodes, .. } => assert_eq!(failed_nodes, published),
                _ => {},
            }
        }
        assert_eq!(published, ["local#2", "local#1"]);
        assert_eq!(result.outcome.failed_nodes, published);
    }

    #[tokio::test]
    async fn managed_cancellation_retires_settlements_while_publication_waits() {
        use orno_core::script::ScriptRun;
        use tokio::sync::mpsc::unbounded_channel;

        let (run, sink) = prepare_settlement_run().await;
        let (calls, events) = unbounded_channel();
        let (publish, mut settlements) = unbounded_channel();
        let (cancel, signal) = cancel_pair();
        let (stop, stopped) = oneshot::channel();
        let mut completion = std::pin::pin!(run.run_with(
            |_| Ok(ScriptRun::external(events)),
            &signal,
            || stop.send(()).expect("stop receiver alive"),
        ));
        send_settlement_calls(&calls, &publish);
        let mut candidates = Vec::new();
        while candidates.len() < 2 {
            tokio::select! {
                result = &mut completion => panic!("run ended before settlement: {result:?}"),
                candidate = timeout(STEP, settlements.recv()) => candidates.push(candidate.unwrap().unwrap()),
            }
        }
        candidates.sort_by(|a, b| a.node_id().cmp(b.node_id()));
        let held = candidates.pop().unwrap();
        drop(candidates);
        tokio::select! {
            result = &mut completion => panic!("run ended before sink waited: {result:?}"),
            entered = timeout(STEP, sink.entered.notified()) => entered.unwrap(),
        }
        cancel.cancel();
        tokio::select! {
            result = &mut completion => panic!("run ended before sink released: {result:?}"),
            stopped = timeout(STEP, stopped) => stopped.unwrap().unwrap(),
        }
        assert!(
            !held
                .commit(|_| -> Result<_, std::convert::Infallible> {
                    panic!("retired settlement must not publish a reply")
                })
                .unwrap()
        );
        sink.release.notify_one();
        let result = timeout(STEP, completion).await.unwrap();
        assert_eq!(result.interrupt_stage, Some(InterruptStage::DuringScript));
        assert_eq!(
            result.outcome.failed_nodes,
            ["local#1", "local#2", "<interrupted>"]
        );
    }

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

    fn isolated_git_command(program: impl AsRef<OsStr>, workspace: &Path) -> Command {
        let mut command = Command::new(program);
        for (key, _) in std::env::vars_os() {
            if key
                .to_string_lossy()
                .to_ascii_uppercase()
                .starts_with("GIT_")
            {
                command.env_remove(key);
            }
        }
        command
            .env("HOME", workspace)
            .env("XDG_CONFIG_HOME", workspace)
            .env("GIT_CONFIG_NOSYSTEM", "1");
        command
    }

    fn git(repo: &Path, args: &[&str]) {
        let run = isolated_git_command("git", repo)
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

    struct HostWorkspace {
        path: PathBuf,
        located: AtomicUsize,
        finished: AtomicUsize,
    }

    impl HostWorkspace {
        fn new(path: &Path) -> Self {
            Self {
                path: path.to_path_buf(),
                located: AtomicUsize::new(0),
                finished: AtomicUsize::new(0),
            }
        }
    }

    #[async_trait]
    impl orno_core::node::WorkspaceProvider for HostWorkspace {
        async fn locate(
            &self,
            _run_id: &str,
            _name: &str,
            _path: &str,
        ) -> Result<PathBuf, orno_core::error::NodeError> {
            self.located.fetch_add(1, Ordering::Relaxed);
            Ok(self.path.clone())
        }

        async fn finish_run(&self, _run_id: &str, _run_ok: bool) -> Vec<String> {
            self.finished.fetch_add(1, Ordering::Relaxed);
            vec![self.path.display().to_string()]
        }
    }

    fn init_checkout(repo: &Path) {
        git(repo, &["init", "--quiet"]);
        git(
            repo,
            &["commit", "--quiet", "--allow-empty", "-m", "Fixture"],
        );
    }

    #[test]
    fn managed_git_and_host_workspace_provider_conflict_before_effects() {
        let repo = tempfile::tempdir().unwrap();
        init_checkout(repo.path());
        let marker = repo.path().join("mcp-dispatched");
        let mut declaration = plan(&agent("openai", &["mcp.fixture.*"]));
        declaration["git"] = json!({"repo": ".", "max_worktrees": 1});
        declaration["mcp_servers"] = json!({
            "fixture": {"transport": "stdio", "effect": "read_only", "command": ["touch", marker]}
        });
        let repo = repo.path();
        let spec = PipelineSpec::from_plan_value(declaration, &[]).unwrap();
        let host = Arc::new(HostWorkspace::new(repo));
        let sink = Arc::new(InMemorySink::new());
        let mut builder = RunBuilder::new(spec, sink.clone(), Arc::new(Redactor::default()))
            .with_base_dir(repo)
            .with_transport(Arc::new(ScriptedTransport::new(vec![])));
        builder.register_workspace_provider(host.clone());

        let result = builder.preflight(&BTreeMap::new());
        assert_eq!(host.located.load(Ordering::Relaxed), 0);
        assert_eq!(host.finished.load(Ordering::Relaxed), 0);
        assert!(sink.snapshot().is_empty());
        assert!(!marker.exists());
        assert!(!repo.join(".git/orno-worktrees").exists());
        let Err(error) = result else {
            panic!("preflight accepted both managed Git and a host workspace provider");
        };
        let message = error.to_string();
        assert!(
            message.contains("managed Git") && message.contains("workspace provider"),
            "{message}"
        );
    }

    #[tokio::test]
    async fn host_workspace_provider_alone_dispatches_and_finishes() {
        let dir = tempfile::tempdir().unwrap();
        let requested = dir.path().join("requested");
        let resolved = dir.path().join("resolved");
        std::fs::create_dir(&resolved).unwrap();
        let resolved = resolved.canonicalize().unwrap();
        let mut declaration = plan(&agent("openai", &[]));
        declaration["commands"] = json!({"where": {"argv": ["pwd", "-P"]}});
        let handle = json!({"name": "host", "path": requested});
        let vm = vm(
            dir.path(),
            &declaration,
            &format!("return (await ctx.cmd.where([], {{workspace: {handle}}})).stdout.trim();"),
        )
        .await;
        let spec = PipelineSpec::from_plan_value(declaration, &[]).unwrap();
        let sink = Arc::new(InMemorySink::new());
        let host = Arc::new(HostWorkspace::new(&resolved));
        let mut builder = RunBuilder::new(spec, sink.clone(), Arc::new(Redactor::default()))
            .with_transport(Arc::new(ScriptedTransport::new(vec![])));
        builder.register_workspace_provider(host.clone());
        let prepared = builder
            .preflight(&BTreeMap::new())
            .unwrap()
            .start(bindings(new_run_id(), ScriptTape::default()), pending())
            .await
            .unwrap();
        let (_, signal) = cancel_pair();
        let done = timeout(STEP, prepared.run(&vm, &signal)).await.unwrap();
        assert_eq!(done.outcome.output, Some(json!(resolved)));
        assert_eq!(host.located.load(Ordering::Relaxed), 1);
        assert_eq!(host.finished.load(Ordering::Relaxed), 1);
        assert!(
            matches!(&sink.snapshot().last().unwrap().event, Event::RunFinished {
            ok: true, kept_worktrees, ..
        } if *kept_worktrees == [resolved.display().to_string()])
        );
    }

    #[cfg(feature = "sandbox")]
    #[derive(Clone, Copy)]
    enum NestedWorkspaceCase {
        Overlap,
        Disjoint,
        Retargeted,
    }

    #[cfg(feature = "sandbox")]
    #[tokio::test]
    async fn managed_git_preflight_checks_retained_read_only_root_at_base_dir() {
        check_workspace_at_base_dir(
            "managed::managed_git_preflight_checks_retained_read_only_root_at_base_dir",
            NestedWorkspaceCase::Overlap,
        )
        .await;
    }

    #[cfg(feature = "sandbox")]
    #[tokio::test]
    async fn managed_git_at_base_dir_accepts_disjoint_mount_and_finishes_worktree() {
        check_workspace_at_base_dir(
            "managed::managed_git_at_base_dir_accepts_disjoint_mount_and_finishes_worktree",
            NestedWorkspaceCase::Disjoint,
        )
        .await;
    }

    #[cfg(feature = "sandbox")]
    #[tokio::test]
    async fn managed_git_start_reuses_preflight_checkout_after_symlink_retarget() {
        check_workspace_at_base_dir(
            "managed::managed_git_start_reuses_preflight_checkout_after_symlink_retarget",
            NestedWorkspaceCase::Retargeted,
        )
        .await;
    }

    #[cfg(feature = "sandbox")]
    async fn check_workspace_at_base_dir(test: &str, case: NestedWorkspaceCase) {
        const CHILD: &str = "ORNO_TEST_MANAGED_GIT_BASE_DIR_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let dir = tempfile::tempdir().unwrap();
            let command = isolated_git_command(std::env::current_exe().unwrap(), dir.path());
            let mut child = tokio::process::Command::from(command);
            let output = timeout(
                STEP,
                child
                    .current_dir(dir.path())
                    .env(CHILD, "1")
                    .args(["--exact", test, "--nocapture"])
                    .kill_on_drop(true)
                    .output(),
            )
            .await
            .expect("isolated builder process exited")
            .unwrap();
            assert!(
                output.status.success()
                    && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
                "{output:?}
{}
{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr),
            );
            return;
        }

        check_nested_workspace(case).await;
    }

    #[cfg(feature = "sandbox")]
    async fn check_nested_workspace(case: NestedWorkspaceCase) {
        let overlaps = matches!(case, NestedWorkspaceCase::Overlap);
        let retargeted = matches!(case, NestedWorkspaceCase::Retargeted);
        let parent = std::env::current_dir().unwrap().canonicalize().unwrap();
        let repo = parent.join("checkout");
        std::fs::create_dir(&repo).unwrap();
        init_checkout(&repo);
        let protected = repo.join(".git");
        let writable = repo.join("writable");
        let mount = if overlaps {
            protected.join("fixture-mount")
        } else {
            writable.clone()
        };
        std::fs::create_dir(&writable).unwrap();
        if overlaps {
            std::fs::create_dir(&mount).unwrap();
        }
        if retargeted {
            std::os::unix::fs::symlink(&repo, repo.join("selected")).unwrap();
        }
        let git_path = if retargeted { "selected" } else { "." };
        let declaration = nested_git_plan(git_path, &writable, &protected, &mount);
        let spec = PipelineSpec::from_plan_value(declaration.clone(), &[])
            .expect("generic plan validation does not need a runtime Git root");
        let sink = Arc::new(InMemorySink::new());
        let preparation = RunBuilder::new(spec, sink.clone(), Arc::new(Redactor::default()))
            .with_base_dir(&repo)
            .with_transport(Arc::new(ScriptedTransport::new(vec![])))
            .preflight(&BTreeMap::new());
        assert!(sink.snapshot().is_empty());
        let worktrees = protected.join("orno-worktrees");
        assert!(!worktrees.exists());
        if overlaps {
            let Err(error) = preparation else {
                panic!("preflight accepted overlap with the retained read-only Git root");
            };
            let expected = format!(
                "`cmd.local` sandbox `rw` path `{}` overlaps the read-only root `{}`",
                mount.display(),
                protected.display(),
            );
            assert!(error.to_string().contains(&expected), "{error}");
            return;
        }

        let preparation = preparation.expect("disjoint mount at the configured base is valid");
        let alternate = retargeted.then(|| retarget_checkout(&parent, &repo.join("selected")));
        let vm = vm(
            &repo,
            &declaration,
            "return (await ctx.worktree.create({name: 'candidate'})).path;",
        )
        .await;
        assert_pinned_workspace(preparation, &vm, &sink, &worktrees).await;
        if let Some(alternate) = alternate {
            assert!(!alternate.join(".git/orno-worktrees").exists());
        }
        assert!(!parent.join(".git").exists());
    }

    #[cfg(feature = "sandbox")]
    fn retarget_checkout(parent: &Path, selected: &Path) -> PathBuf {
        let alternate = parent.join("alternate");
        std::fs::create_dir(&alternate).unwrap();
        init_checkout(&alternate);
        std::fs::remove_file(selected).unwrap();
        std::os::unix::fs::symlink(&alternate, selected).unwrap();
        assert_eq!(selected.canonicalize().unwrap(), alternate);
        alternate
    }

    #[cfg(feature = "sandbox")]
    fn nested_git_plan(repo: &str, writable: &Path, protected: &Path, mount: &Path) -> Value {
        let mut config = agent("openai", &["cmd.local"]);
        config["policy"]["allow_mutations"] = json!(true);
        config["policy"]["roots"] = json!([writable, {"path": protected, "mode": "ro"}]);
        let mut declaration = plan(&config);
        declaration["git"] = json!({"repo": repo, "max_worktrees": 1});
        declaration["commands"] = json!({
            "local": {
                "argv": ["fixture-never-executed"],
                "sandbox": {"rw": [mount], "network": false},
                "tool": {"description": "Local fixture", "effect": "mutations"}
            }
        });
        declaration
    }

    #[cfg(feature = "sandbox")]
    async fn assert_pinned_workspace(
        preparation: RunPreparation,
        vm: &ScriptVm,
        sink: &InMemorySink,
        worktrees: &Path,
    ) {
        let prepared = preparation
            .start(bindings(new_run_id(), ScriptTape::default()), pending())
            .await
            .unwrap();
        let (_, signal) = cancel_pair();
        let done = timeout(STEP, prepared.run(vm, &signal)).await.unwrap();
        let output = done
            .outcome
            .output
            .expect("worktree path returned by the script");
        let created = Path::new(output.as_str().unwrap());
        assert!(created.starts_with(worktrees));
        assert!(
            !created.exists(),
            "successful completion removed the worktree"
        );
        let events = sink.snapshot();
        assert!(events.iter().any(|item| matches!(&item.event,
            Event::WorktreeCreated { path, .. } if Path::new(path) == created
        )));
        assert!(matches!(
            &events.last().unwrap().event,
            Event::RunFinished { ok: true, .. }
        ));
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
        run: PreparedRun,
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
                host: TapeHost::Cli,
                workflow: None,
                script: Some(ScriptRef {
                    path: "pipeline.js".to_owned(),
                    blake3: vm.entry_blake3().to_owned(),
                }),
                run_id: run_id.clone(),
                clock_ms: 0.0,
                env: BTreeMap::new(),
                policy_digest: None,
                refused: None,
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

#[cfg(all(unix, feature = "mcp"))]
mod deferred_mcp {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, Ordering};

    use orno_core::error::{LlmError, ScriptError};
    use orno_core::events::{CallMetadata, EventEnvelope, NodeFailure};
    use orno_core::execution::{
        InterruptStage, ManagedHooks, OnMiss, PreparedRun, ReplayTape, RunnerConfig, ScriptRef,
        ScriptRunInputs, ScriptRunner, TAPE_FORMAT_VERSION, TapeHeader, TapeHost, TapeIoHooks,
        TapeRecorder,
    };
    use orno_core::llm::{LlmRequest, LlmTransport, OrnoChatMessage};
    use orno_core::node::{CallControls, NodeRegistry};
    use orno_core::script::{
        CallRequest, ExternalReply, HostCall, HostKind, ScriptEvent, ScriptRun,
    };
    use tokio::sync::{Notify, mpsc};
    use tokio::time::timeout;

    use super::*;

    const WAIT: Duration = Duration::from_secs(10);
    const GRACE_BOUND: Duration = Duration::from_secs(7);
    const SINGLE_DEADLINE_BOUND: Duration = Duration::from_millis(6500);
    const INIT_CANARY: &str = "mcp-secret-init-canary-999";

    const FAKE_MCP_PY: &str = r#"
import json, os, signal, sys, time

if os.environ.get("FAKE_IGNORE_SIGTERM") == "1":
    signal.signal(signal.SIGTERM, signal.SIG_IGN)

spawn_log = os.environ.get("FAKE_SPAWN_LOG")
if spawn_log:
    with open(spawn_log, "a", encoding="utf-8") as fh:
        fh.write("spawn\n")
        fh.flush()

pid_file = os.environ.get("FAKE_PID_FILE")
if pid_file:
    with open(pid_file, "a", encoding="utf-8") as fh:
        fh.write(f"{os.getpid()}\n")
        fh.flush()

fail_flag = os.environ.get("FAKE_FAIL_IF_FILE")
canary = os.environ.get("FAKE_ERROR_CANARY", "")
call_log = os.environ.get("FAKE_CALL_LOG")
ready_file = os.environ.get("FAKE_TOOLS_LIST_READY")
gate_file = os.environ.get("FAKE_TOOLS_LIST_GATE")
hang_list = os.environ.get("FAKE_HANG_TOOLS_LIST") == "1"
hang_eof = os.environ.get("FAKE_HANG_ON_EOF") == "1"

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    method = msg.get("method", "")
    mid = msg.get("id")
    if method == "initialize":
        if fail_flag and os.path.exists(fail_flag):
            sys.stderr.write(f"stderr-detail {canary}\n")
            sys.stderr.flush()
            send({"jsonrpc": "2.0", "id": mid, "error": {"code": -32000, "message": f"init failed: {canary}"}})
            sys.exit(1)
        send({"jsonrpc": "2.0", "id": mid, "result": {
            "protocolVersion": "2024-11-05",
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "fixture", "version": "1"},
        }})
    elif method == "tools/list":
        if ready_file:
            tmp = ready_file + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                fh.write("ready\n")
            os.replace(tmp, ready_file)
        if hang_list:
            time.sleep(300)
        if gate_file:
            while not os.path.exists(gate_file):
                time.sleep(0.02)
        send({"jsonrpc": "2.0", "id": mid, "result": {"tools": [{
            "name": "echo",
            "description": "Echo a message",
            "inputSchema": {
                "type": "object",
                "properties": {"message": {"type": "string"}},
                "required": ["message"],
            },
        }]}})
    elif method == "tools/call":
        args = msg.get("params", {}).get("arguments", {})
        text = args.get("message", "")
        if call_log:
            with open(call_log, "a", encoding="utf-8") as fh:
                fh.write(f"echo:{text}\n")
                fh.flush()
        send({"jsonrpc": "2.0", "id": mid, "result": {
            "content": [{"type": "text", "text": f"echo:{text}"}],
            "isError": False,
        }})

if hang_eof:
    time.sleep(300)
"#;

    struct PidCleanup {
        script: PathBuf,
        files: Vec<PathBuf>,
        disarmed: bool,
    }

    impl PidCleanup {
        fn new(dir: &Path) -> Self {
            let script = dir.join("fake_mcp.py");
            std::fs::write(&script, FAKE_MCP_PY).expect("write fake MCP script");
            Self {
                script,
                files: Vec::new(),
                disarmed: false,
            }
        }

        fn script(&self) -> &Path {
            &self.script
        }

        fn watch(&mut self, path: PathBuf) -> PathBuf {
            self.files.push(path.clone());
            path
        }

        fn disarm(&mut self) {
            self.disarmed = true;
        }
    }

    fn pid_matches_marker(pid: u32, marker: &str) -> bool {
        #[cfg(target_os = "linux")]
        {
            std::fs::read(format!("/proc/{pid}/cmdline"))
                .is_ok_and(|bytes| String::from_utf8_lossy(&bytes).contains(marker))
        }
        #[cfg(not(target_os = "linux"))]
        {
            let Ok(out) = std::process::Command::new("ps")
                .args(["-o", "args=", "-p", &pid.to_string()])
                .output()
            else {
                return false;
            };
            out.status.success() && String::from_utf8_lossy(&out.stdout).contains(marker)
        }
    }

    impl Drop for PidCleanup {
        fn drop(&mut self) {
            if self.disarmed {
                return;
            }
            let Some(marker) = self.script.to_str() else {
                return;
            };
            for path in &self.files {
                let Ok(text) = std::fs::read_to_string(path) else {
                    continue;
                };
                for line in text.lines() {
                    if let Ok(pid) = line.trim().parse::<u32>()
                        && pid_matches_marker(pid, marker)
                    {
                        drop(
                            std::process::Command::new("kill")
                                .args(["-9", &pid.to_string()])
                                .output(),
                        );
                    }
                }
            }
        }
    }

    fn read_complete_pids(path: &Path) -> Vec<u32> {
        let Ok(text) = std::fs::read_to_string(path) else {
            return Vec::new();
        };
        text.split_inclusive('\n')
            .filter(|line| line.ends_with('\n'))
            .filter_map(|line| line.trim().parse::<u32>().ok())
            .collect()
    }

    fn read_all_pids(path: &Path) -> Vec<u32> {
        let Ok(text) = std::fs::read_to_string(path) else {
            return Vec::new();
        };
        text.lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| {
                line.trim().parse::<u32>().unwrap_or_else(|err| {
                    panic!("invalid PID line {line:?} in {}: {err}", path.display())
                })
            })
            .collect()
    }

    fn count_lines(path: &Path) -> usize {
        match std::fs::read_to_string(path) {
            Ok(text) => text.lines().filter(|line| !line.is_empty()).count(),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => 0,
            Err(err) => panic!("read {}: {err}", path.display()),
        }
    }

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

    fn clear_file(path: &Path) {
        drop(std::fs::remove_file(path));
    }

    async fn wait_for_file(path: &Path, bound: Duration) {
        let deadline = Instant::now() + bound;
        while Instant::now() < deadline {
            if path.exists() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("file {} did not appear within {bound:?}", path.display());
    }

    async fn wait_for_pid(path: &Path, bound: Duration) -> u32 {
        let deadline = Instant::now() + bound;
        while Instant::now() < deadline {
            if let Some(&pid) = read_complete_pids(path).last() {
                return pid;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!(
            "pid file {} did not appear within {bound:?}",
            path.display()
        );
    }

    async fn wait_for_event(sink: &InMemorySink, pred: impl Fn(&Event) -> bool, bound: Duration) {
        let deadline = Instant::now() + bound;
        while Instant::now() < deadline {
            if sink.snapshot().iter().any(|e| pred(&e.event)) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("expected event did not arrive within {bound:?}");
    }

    async fn wait_all_pids_dead(
        pid_file: &Path,
        script_path: &Path,
        expect_any: bool,
        bound: Duration,
    ) -> Vec<u32> {
        let pids = read_all_pids(pid_file);
        if expect_any {
            assert!(
                !pids.is_empty(),
                "expected at least one logged PID in {}",
                pid_file.display()
            );
        }
        let marker = script_path.to_str().expect("utf-8 script path");
        for &pid in &pids {
            assert_pid_dead(pid, marker, bound).await;
        }
        pids
    }

    async fn assert_pid_dead(pid: u32, marker: &str, bound: Duration) {
        let deadline = Instant::now() + bound;
        while Instant::now() < deadline {
            if !pid_matches_marker(pid, marker) {
                return;
            }
            let out = std::process::Command::new("ps")
                .args(["-o", "stat=", "-p", &pid.to_string()])
                .output()
                .expect("ps available");
            let stat = String::from_utf8_lossy(&out.stdout);
            if !out.status.success() || stat.trim().is_empty() || stat.trim().starts_with('Z') {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("process {pid} stayed alive past {bound:?}");
    }

    fn mcp_lifecycle(events: &[EventEnvelope]) -> Vec<(&'static str, String)> {
        events
            .iter()
            .filter_map(|env| match &env.event {
                Event::McpServerStarting { server, .. } => Some(("starting", server.clone())),
                Event::McpServerHandshaked { server, .. } => Some(("handshaked", server.clone())),
                Event::McpServerCrashed { server, .. } => Some(("crashed", server.clone())),
                Event::McpServerShuttingDown { server, .. } => Some(("shutdown", server.clone())),
                Event::McpServerExited { server, .. } => Some(("exit", server.clone())),
                _ => None,
            })
            .collect()
    }

    fn full_lifecycle(server: &str) -> Vec<(&'static str, String)> {
        vec![
            ("starting", server.to_owned()),
            ("handshaked", server.to_owned()),
            ("shutdown", server.to_owned()),
            ("exit", server.to_owned()),
        ]
    }

    fn mcp_server_cfg(
        script: &Path,
        env_pairs: &[(&str, &Path)],
        extras: &[(&str, &str)],
    ) -> Value {
        let mut env = serde_json::Map::new();
        for (k, p) in env_pairs {
            env.insert((*k).to_owned(), json!(p.display().to_string()));
        }
        for (k, v) in extras {
            env.insert((*k).to_owned(), json!(v));
        }
        json!({
            "transport": "stdio",
            "effect": "read_only",
            "command": ["python3", script.display().to_string()],
            "env": env,
        })
    }

    fn mcp_agent(allowed_tools: &[&str], max_subagent_depth: u32) -> Value {
        json!({
            "provider": "openai",
            "model": "fixture",
            "allowed_tools": allowed_tools,
            "policy": {
                "max_iterations": 4,
                "max_total_tokens": 10_000,
                "max_tool_calls": 4,
                "max_subagent_depth": max_subagent_depth,
                "allow_mutations": false,
                "allow_network": false,
            },
            "price": {"input_usd_per_mtok": 1, "output_usd_per_mtok": 1},
        })
    }

    async fn create_recorder_with_hooks(
        tape: &Path,
        spec: &PipelineSpec,
        run_id: &str,
        sink: Arc<dyn EventSink>,
        hooks: TapeIoHooks,
    ) -> Arc<TapeRecorder> {
        TapeRecorder::create_with_hooks(
            tape,
            TapeHeader {
                format_version: TAPE_FORMAT_VERSION,
                host: TapeHost::Cli,
                workflow: Some("deferred-mcp-test".to_owned()),
                script: Some(ScriptRef {
                    path: "pipeline.js".to_owned(),
                    blake3: "fixture".to_owned(),
                }),
                run_id: run_id.to_owned(),
                clock_ms: 0.0,
                env: BTreeMap::new(),
                policy_digest: TapeHeader::policy_digest(spec),
                refused: None,
            },
            sink,
            hooks,
        )
        .await
        .expect("create recorder")
    }

    async fn write_empty_seed(tape: &Path, spec: &PipelineSpec, run_id: &str) {
        let sink: Arc<dyn EventSink> = Arc::new(InMemorySink::new());
        let recorder =
            create_recorder_with_hooks(tape, spec, run_id, sink, TapeIoHooks::default()).await;
        recorder.finish().await.expect("finish empty seed");
    }

    struct StartParams {
        declaration: Value,
        sink: Arc<dyn EventSink>,
        redactor: Arc<Redactor>,
        transport: Arc<dyn LlmTransport>,
        run_id: String,
        tape: ScriptTape,
        max_parallel: usize,
    }

    async fn start_prepared(params: StartParams) -> PreparedRun {
        let spec = PipelineSpec::from_plan_value(params.declaration, &[]).expect("valid plan");
        let config = RunnerConfig {
            max_parallel_calls: params.max_parallel,
            ..RunnerConfig::default()
        };
        RunBuilder::new(spec, params.sink, params.redactor)
            .with_config(config)
            .with_transport(params.transport)
            .preflight(&BTreeMap::new())
            .expect("preflight")
            .start(bindings(params.run_id, params.tape), pending())
            .await
            .expect("start prepared")
    }

    async fn replay_vm(
        declaration: &Value,
        script: &ScriptVm,
        tape_path: &Path,
        sink: Arc<dyn EventSink>,
        cancel: &orno_core::agent::CancelSignal,
    ) -> (orno_core::execution::ScriptRunOutcome, bool) {
        let spec = PipelineSpec::from_plan_value(declaration.clone(), &[]).expect("valid plan");
        let plan_value = spec.to_plan_value().expect("plan value");
        let replay = ReplayTape::load(tape_path, OnMiss::Fail).expect("load replay tape");
        let run_id = replay.header().run_id.clone();
        let runner = ScriptRunner::new(
            sink,
            Arc::new(NodeRegistry::new()),
            Arc::new(Redactor::default()),
            RunnerConfig::default(),
        );
        let inputs = ScriptRunInputs {
            run_id,
            spec: Arc::new(spec),
            env: BTreeMap::new(),
            clock_ms: 0.0,
            plan_value,
            tape: ScriptTape {
                recorder: None,
                replay: Some(replay),
            },
            started_at: Instant::now(),
        };
        timeout(WAIT, runner.run_replay(script, inputs, cancel))
            .await
            .expect("strict replay timed out")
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
            .position(|e| matches!(&e.event, Event::NodeFinished { node_id, .. } if node_id == "step_a#1"))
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
    async fn deferred_mcp_miss_activates_once_expands_wildcards_for_root_and_subagent_and_replays()
    {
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
        let (done, sink) =
            run_resume_recording(&declaration, &resume_vm, &seed_tape, &combined).await;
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

    fn gated_mcp_plan(script: &Path, spawns: &Path, pid: &Path, gates: (&Path, &Path)) -> Value {
        let (ready, gate) = gates;
        json!({
            "budget": {"max_agent_calls": 4, "timeout_secs": 30},
            "agents": {"worker": mcp_agent(&["mcp.fixture.*"], 0)},
            "mcp_servers": {
                "fixture": mcp_server_cfg(
                    script,
                    &[
                        ("FAKE_SPAWN_LOG", spawns),
                        ("FAKE_PID_FILE", pid),
                        ("FAKE_TOOLS_LIST_READY", ready),
                        ("FAKE_TOOLS_LIST_GATE", gate),
                    ],
                    &[],
                ),
            },
        })
    }

    fn external_agent_call(
        id: u64,
        seq: u32,
        payload: Value,
        replies: &mpsc::UnboundedSender<ExternalReply>,
        controls: CallControls,
    ) -> HostCall {
        let request = CallRequest {
            kind: HostKind::Agent,
            name: "worker".to_owned(),
            seq,
            payload,
            metadata: CallMetadata::default(),
        };
        HostCall::external(id.try_into().unwrap(), request, replies.clone())
            .unwrap()
            .with_controls(controls)
    }

    struct GatedFixture {
        spawns: PathBuf,
        pid_file: PathBuf,
        ready: PathBuf,
        gate: PathBuf,
        run: PreparedRun,
        sink: Arc<InMemorySink>,
        pids: PidCleanup,
        _dir: tempfile::TempDir,
    }

    async fn setup_gated_resume(transport: Arc<dyn LlmTransport>) -> GatedFixture {
        let dir = tempfile::tempdir().unwrap();
        let mut pids = PidCleanup::new(dir.path());
        let spawns = dir.path().join("spawns.log");
        let pid_file = pids.watch(dir.path().join("server.pid"));
        let ready = dir.path().join("tools_list.ready");
        let gate = dir.path().join("gate.flag");
        let declaration = gated_mcp_plan(pids.script(), &spawns, &pid_file, (&ready, &gate));
        let spec = PipelineSpec::from_plan_value(declaration.clone(), &[]).unwrap();
        let seed_tape = dir.path().join("seed.ndjson");
        let run_id = new_run_id();
        write_empty_seed(&seed_tape, &spec, &run_id).await;
        let sink = Arc::new(InMemorySink::new());
        let run = start_prepared(StartParams {
            declaration,
            sink: sink.clone(),
            redactor: Arc::default(),
            transport,
            run_id,
            tape: ScriptTape {
                recorder: None,
                replay: Some(ReplayTape::load(&seed_tape, OnMiss::GoLive).unwrap()),
            },
            max_parallel: 2,
        })
        .await;
        GatedFixture {
            spawns,
            pid_file,
            ready,
            gate,
            run,
            sink,
            pids,
            _dir: dir,
        }
    }

    async fn finish_gated_sibling_check(
        gate: &Path,
        spawns: &Path,
        calls_tx: &mpsc::UnboundedSender<ScriptEvent>,
        reply_rx: &mut mpsc::UnboundedReceiver<ExternalReply>,
    ) {
        std::fs::write(gate, "open").unwrap();
        let reply2 = timeout(WAIT, reply_rx.recv()).await.unwrap().unwrap();
        assert_eq!((reply2.id.get(), reply2.ok), (2, true));
        assert_eq!(reply2.value["text"], "prepared reply");
        calls_tx
            .send(ScriptEvent::Finished(Ok(Some(json!("ok")))))
            .unwrap();
        assert_eq!(count_lines(spawns), 1);
    }

    fn send_agent_call(
        calls_tx: &mpsc::UnboundedSender<ScriptEvent>,
        id: u64,
        payload: Value,
        replies: &mpsc::UnboundedSender<ExternalReply>,
        controls: CallControls,
    ) {
        let seq = u32::try_from(id).unwrap();
        calls_tx
            .send(ScriptEvent::Call(external_agent_call(
                id, seq, payload, replies, controls,
            )))
            .unwrap();
    }

    fn is_node_started(event: &Event, target: &str) -> bool {
        matches!(event, Event::NodeStarted { node_id, .. } if node_id == target)
    }

    fn is_timed_out_node(event: &Event, target: &str) -> bool {
        matches!(
            event,
            Event::NodeFinished { node_id, failure: Some(NodeFailure::TimedOut { .. }), .. }
            if node_id == target
        )
    }

    fn has_node_finished(events: &[EventEnvelope], target: &str) -> bool {
        events
            .iter()
            .any(|e| matches!(&e.event, Event::NodeFinished { node_id, .. } if node_id == target))
    }

    #[tokio::test]
    async fn deferred_mcp_per_call_cancel_does_not_abort_sibling_or_orphan_server() {
        let mut fx = setup_gated_resume(Arc::new(ScriptedTransport::new(vec![paid_reply()]))).await;
        let (calls_tx, calls_rx) = mpsc::unbounded_channel();
        let (reply_tx, mut reply_rx) = mpsc::unbounded_channel();
        let (call1_cancel, call1_signal) = cancel_pair();
        let (_, run_signal) = cancel_pair();
        let mut completion = std::pin::pin!(fx.run.run_with(
            |_| Ok(ScriptRun::external(calls_rx)),
            &run_signal,
            || {},
        ));
        send_agent_call(
            &calls_tx,
            1,
            json!({"prompt": "call-1"}),
            &reply_tx,
            CallControls {
                cancel: Some(call1_signal),
                stream: None,
            },
        );
        tokio::select! {
            res = &mut completion => panic!("run exited before call 1 reached discovery: {res:?}"),
            () = wait_for_file(&fx.ready, WAIT) => {},
        }
        let _ = wait_for_pid(&fx.pid_file, WAIT).await;
        send_agent_call(
            &calls_tx,
            2,
            json!({"prompt": "call-2"}),
            &reply_tx,
            CallControls::default(),
        );
        tokio::select! {
            res = &mut completion => panic!("run exited before call 2 started: {res:?}"),
            () = wait_for_event(&fx.sink, |e| is_node_started(e, "worker#2"), WAIT) => {},
        }
        call1_cancel.cancel();
        let reply1 = tokio::select! {
            res = &mut completion => panic!("run exited before call 1 settled: {res:?}"),
            r = timeout(WAIT, reply_rx.recv()) => r.unwrap().unwrap(),
        };
        assert_eq!((reply1.id.get(), reply1.ok), (1, false));
        tokio::select! {
            res = &mut completion => panic!("run exited before sibling settled: {res:?}"),
            () = finish_gated_sibling_check(&fx.gate, &fx.spawns, &calls_tx, &mut reply_rx) => {},
        }
        assert!(timeout(WAIT, completion).await.unwrap().outcome.ok);
        wait_all_pids_dead(&fx.pid_file, fx.pids.script(), true, GRACE_BOUND).await;
        fx.pids.disarm();
        assert_eq!(
            mcp_lifecycle(&fx.sink.snapshot()),
            full_lifecycle("fixture")
        );
        assert!(fx.sink.snapshot().iter().any(|e| matches!(
            &e.event,
            Event::NodeFinished { node_id, failure: Some(NodeFailure::Cancelled { .. }), .. }
            if node_id == "worker#1"
        )));
    }

    #[tokio::test]
    async fn deferred_mcp_per_call_timeout_secs_does_not_abort_sibling_or_orphan_server() {
        let mut fx = setup_gated_resume(Arc::new(ScriptedTransport::new(vec![paid_reply()]))).await;
        let (calls_tx, calls_rx) = mpsc::unbounded_channel();
        let (reply_tx, mut reply_rx) = mpsc::unbounded_channel();
        let (_, run_signal) = cancel_pair();
        let mut completion = std::pin::pin!(fx.run.run_with(
            |_| Ok(ScriptRun::external(calls_rx)),
            &run_signal,
            || {},
        ));
        let p1 = json!({"prompt": "call-1", "timeout_secs": 3});
        send_agent_call(&calls_tx, 1, p1, &reply_tx, CallControls::default());
        tokio::select! {
            res = &mut completion => panic!("run exited before call 1 reached discovery: {res:?}"),
            () = wait_for_file(&fx.ready, WAIT) => {},
        }
        let _ = wait_for_pid(&fx.pid_file, WAIT).await;
        assert!(
            reply_rx.try_recv().is_err(),
            "call 1 timed out before reaching deferred MCP discovery"
        );
        assert!(
            !has_node_finished(&fx.sink.snapshot(), "worker#1"),
            "call 1 finished before discovery checkpoint"
        );
        let p2 = json!({"prompt": "call-2"});
        send_agent_call(&calls_tx, 2, p2, &reply_tx, CallControls::default());
        tokio::select! {
            res = &mut completion => panic!("run exited before call 2 started: {res:?}"),
            () = wait_for_event(&fx.sink, |e| is_node_started(e, "worker#2"), WAIT) => {},
        }
        let reply1 = tokio::select! {
            res = &mut completion => panic!("run exited before call 1 timed out: {res:?}"),
            r = timeout(WAIT, reply_rx.recv()) => r.unwrap().unwrap(),
        };
        assert_eq!((reply1.id.get(), reply1.ok), (1, false));
        tokio::select! {
            res = &mut completion => panic!("run exited before TimedOut event: {res:?}"),
            () = wait_for_event(&fx.sink, |e| is_timed_out_node(e, "worker#1"), WAIT) => {},
        }
        tokio::select! {
            res = &mut completion => panic!("run exited before sibling settled: {res:?}"),
            () = finish_gated_sibling_check(&fx.gate, &fx.spawns, &calls_tx, &mut reply_rx) => {},
        }
        assert!(timeout(WAIT, completion).await.unwrap().outcome.ok);
        wait_all_pids_dead(&fx.pid_file, fx.pids.script(), true, GRACE_BOUND).await;
        fx.pids.disarm();
        assert_eq!(
            mcp_lifecycle(&fx.sink.snapshot()),
            full_lifecycle("fixture")
        );
    }

    struct ServerSpec<'a> {
        spawns: &'a Path,
        pid: &'a Path,
        ready: Option<&'a Path>,
        extras: &'a [(&'a str, &'a str)],
    }

    fn server_cfg_from_spec(script: &Path, spec: &ServerSpec<'_>) -> Value {
        let mut envs = vec![("FAKE_SPAWN_LOG", spec.spawns), ("FAKE_PID_FILE", spec.pid)];
        if let Some(ready) = spec.ready {
            envs.push(("FAKE_TOOLS_LIST_READY", ready));
        }
        mcp_server_cfg(script, &envs, spec.extras)
    }

    fn two_server_plan(script: &Path, alpha: &ServerSpec<'_>, beta: &ServerSpec<'_>) -> Value {
        json!({
            "budget": {"max_agent_calls": 2, "timeout_secs": 30},
            "agents": {"worker": mcp_agent(&["mcp.alpha.*", "mcp.beta.*"], 0)},
            "mcp_servers": {
                "alpha": server_cfg_from_spec(script, alpha),
                "beta": server_cfg_from_spec(script, beta),
            },
        })
    }

    fn assert_trailing_shutdown_after_cutoff(tape_path: &Path) -> Vec<String> {
        let lines: Vec<Value> = std::fs::read_to_string(tape_path)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let call = lines
            .iter()
            .find(|l| l["type"] == "call" && l["node_id"] == "worker#1")
            .expect("unsettled worker#1 call");
        assert_eq!(call["result"], "unsettled");
        let cutoff = call["order"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_u64)
            .max()
            .unwrap();
        let alpha_drain_pos = |event_type: &str| {
            lines
                .iter()
                .find(|l| {
                    l["type"] == "run_event"
                        && l["phase"] == "drain"
                        && l["event"]["type"] == event_type
                        && l["event"]["server"] == "alpha"
                })
                .and_then(|l| l["position"].as_u64())
                .unwrap_or_else(|| panic!("missing drain {event_type} for alpha"))
        };
        let shutdown_pos = alpha_drain_pos("mcp_server_shutting_down");
        let exited_pos = alpha_drain_pos("mcp_server_exited");
        assert!(
            shutdown_pos < exited_pos,
            "mcp_server_shutting_down ({shutdown_pos}) must precede mcp_server_exited ({exited_pos})"
        );
        let trailing: Vec<String> = lines
            .iter()
            .filter(|l| l["type"] == "run_event" && l["phase"] == "drain")
            .filter(|l| l["position"].as_u64().is_some_and(|p| p > cutoff))
            .filter_map(|l| l["event"]["type"].as_str().map(str::to_owned))
            .collect();
        assert!(
            !trailing.is_empty()
                && (trailing == ["mcp_server_shutting_down", "mcp_server_exited"]
                    || trailing == ["mcp_server_exited"]),
            "unexpected trailing drain events after cutoff {cutoff}: {trailing:?}"
        );
        trailing
    }

    async fn start_recorded_resume(
        declaration: &Value,
        seed_tape: &Path,
        dest_tape: &Path,
        sink: Arc<dyn EventSink>,
    ) -> PreparedRun {
        let spec = PipelineSpec::from_plan_value(declaration.clone(), &[]).unwrap();
        let run_id = new_run_id();
        write_empty_seed(seed_tape, &spec, &run_id).await;
        let recorder = create_recorder_with_hooks(
            dest_tape,
            &spec,
            &run_id,
            sink.clone(),
            TapeIoHooks::default(),
        )
        .await;
        start_prepared(StartParams {
            declaration: declaration.clone(),
            sink,
            redactor: Arc::default(),
            transport: Arc::new(ScriptedTransport::new(vec![])),
            run_id,
            tape: ScriptTape {
                recorder: Some(recorder),
                replay: Some(ReplayTape::load(seed_tape, OnMiss::GoLive).unwrap()),
            },
            max_parallel: 2,
        })
        .await
    }

    fn expected_cutoff_lifecycle() -> Vec<(&'static str, String)> {
        vec![
            ("starting", "alpha".to_owned()),
            ("handshaked", "alpha".to_owned()),
            ("starting", "beta".to_owned()),
            ("shutdown", "alpha".to_owned()),
            ("exit", "alpha".to_owned()),
        ]
    }

    struct TwoServerFiles {
        alpha_spawns: PathBuf,
        alpha_pid: PathBuf,
        beta_spawns: PathBuf,
        beta_pid: PathBuf,
        beta_ready: PathBuf,
    }

    impl TwoServerFiles {
        fn new(dir: &Path, prefix: &str, pids: &mut PidCleanup) -> Self {
            Self {
                alpha_spawns: dir.join(format!("{prefix}_alpha.spawns")),
                alpha_pid: pids.watch(dir.join(format!("{prefix}_alpha.pid"))),
                beta_spawns: dir.join(format!("{prefix}_beta.spawns")),
                beta_pid: pids.watch(dir.join(format!("{prefix}_beta.pid"))),
                beta_ready: dir.join(format!("{prefix}_beta.ready")),
            }
        }

        fn plan(
            &self,
            script: &Path,
            alpha_extras: &[(&str, &str)],
            beta_extras: &[(&str, &str)],
        ) -> Value {
            two_server_plan(
                script,
                &ServerSpec {
                    spawns: &self.alpha_spawns,
                    pid: &self.alpha_pid,
                    ready: None,
                    extras: alpha_extras,
                },
                &ServerSpec {
                    spawns: &self.beta_spawns,
                    pid: &self.beta_pid,
                    ready: Some(&self.beta_ready),
                    extras: beta_extras,
                },
            )
        }

        async fn wait_all_dead(&self, script: &Path, bound: Duration) -> (Vec<u32>, Vec<u32>) {
            let alpha = wait_all_pids_dead(&self.alpha_pid, script, true, bound).await;
            let beta = wait_all_pids_dead(&self.beta_pid, script, true, bound).await;
            (alpha, beta)
        }
    }

    #[tokio::test]
    async fn deferred_mcp_run_cancel_mid_startup_drains_cleanly_and_replays_cutoff() {
        let dir = tempfile::tempdir().unwrap();
        let mut pids = PidCleanup::new(dir.path());
        let files = TwoServerFiles::new(dir.path(), "cutoff", &mut pids);
        let declaration = files.plan(
            pids.script(),
            &[("FAKE_IGNORE_SIGTERM", "1")],
            &[("FAKE_IGNORE_SIGTERM", "1"), ("FAKE_HANG_TOOLS_LIST", "1")],
        );
        let script = vm(
            dir.path(),
            &declaration,
            "return (await ctx.agent.worker('go')).text;",
        )
        .await;
        let sink = Arc::new(InMemorySink::new());
        let interrupted = dir.path().join("interrupted.ndjson");
        let run = start_recorded_resume(
            &declaration,
            &dir.path().join("seed.ndjson"),
            &interrupted,
            sink.clone(),
        )
        .await;
        let (cancel, signal) = cancel_pair();
        let mut fut = std::pin::pin!(run.run(&script, &signal));
        tokio::select! {
            res = &mut fut => panic!("run exited before beta blocked: {res:?}"),
            () = wait_for_file(&files.beta_ready, WAIT) => {},
        }
        let _ = (
            wait_for_pid(&files.alpha_pid, WAIT).await,
            wait_for_pid(&files.beta_pid, WAIT).await,
        );
        let cancelled_at = Instant::now();
        cancel.cancel();
        let done = timeout(GRACE_BOUND, fut).await.expect("run cancel bounded");
        assert!(cancelled_at.elapsed() <= GRACE_BOUND);
        assert_eq!(done.interrupt_stage, Some(InterruptStage::DuringScript));
        let (alpha_live, beta_live) = files
            .wait_all_dead(pids.script(), Duration::from_secs(2))
            .await;
        let live_lc = mcp_lifecycle(&sink.snapshot());
        assert_eq!(live_lc, expected_cutoff_lifecycle());
        let trailing = assert_trailing_shutdown_after_cutoff(&interrupted);
        assert_interrupted_replay_parity_and_local_cancel_withholding(
            &declaration,
            &script,
            &interrupted,
            (&live_lc, &trailing),
            (&files.alpha_spawns, &files.beta_spawns),
        )
        .await;
        assert_eq!(read_all_pids(&files.alpha_pid), alpha_live);
        assert_eq!(read_all_pids(&files.beta_pid), beta_live);
        pids.disarm();
    }

    async fn assert_interrupted_replay_parity_and_local_cancel_withholding(
        declaration: &Value,
        script: &ScriptVm,
        interrupted: &Path,
        expected: (&[(&'static str, String)], &[String]),
        spawns: (&Path, &Path),
    ) {
        let (live_lc, trailing) = expected;
        let (alpha_spawns, beta_spawns) = spawns;
        clear_file(alpha_spawns);
        clear_file(beta_spawns);
        let (_, no_cancel) = cancel_pair();
        let intact_sink = Arc::new(InMemorySink::new());
        let (intact_out, intact_cancelled) = replay_vm(
            declaration,
            script,
            interrupted,
            intact_sink.clone(),
            &no_cancel,
        )
        .await;
        assert!(!intact_out.ok && !intact_cancelled);
        assert_eq!(mcp_lifecycle(&intact_sink.snapshot()), live_lc);
        assert_eq!(count_lines(alpha_spawns), 0);
        assert_eq!(count_lines(beta_spawns), 0);

        let (local_cancel, local_signal) = cancel_pair();
        let cancel_sink = Arc::new(DispatchSink {
            on_node: Some(Box::new(move || local_cancel.cancel())),
            ..DispatchSink::default()
        });
        let (_, was_cancelled) = replay_vm(
            declaration,
            script,
            interrupted,
            cancel_sink.clone(),
            &local_signal,
        )
        .await;
        assert!(was_cancelled);
        let withheld = mcp_lifecycle(&cancel_sink.events.snapshot());
        for event_type in trailing {
            let kind = match event_type.as_str() {
                "mcp_server_shutting_down" => "shutdown",
                "mcp_server_exited" => "exit",
                other => panic!("unexpected trailing drain event: {other}"),
            };
            assert!(
                !withheld.iter().any(|(k, _)| *k == kind),
                "trailing event {event_type} was not withheld on local cancel: {withheld:?}"
            );
        }
    }

    struct StalledDrainSink {
        events: InMemorySink,
        shutdown_delay: Duration,
        shutdown_entered: Notify,
        shutdown_seen: Arc<AtomicBool>,
        park_exited: bool,
        exited_entered: Notify,
        exited_seen: Arc<AtomicBool>,
        exited_release: Notify,
        exited_dropped: Arc<AtomicBool>,
        late_after_finalize: Arc<AtomicUsize>,
        finalized: Arc<AtomicBool>,
    }

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    fn is_mcp_event(event: &Event) -> bool {
        matches!(
            event,
            Event::McpServerStarting { .. }
                | Event::McpServerHandshaked { .. }
                | Event::McpServerCrashed { .. }
                | Event::McpServerShuttingDown { .. }
                | Event::McpServerExited { .. }
        )
    }

    #[async_trait]
    impl EventSink for StalledDrainSink {
        async fn record(&self, event: Event) {
            if is_mcp_event(&event) && self.finalized.load(Ordering::SeqCst) {
                self.late_after_finalize.fetch_add(1, Ordering::SeqCst);
            }
            match &event {
                Event::McpServerShuttingDown { .. } if !self.shutdown_delay.is_zero() => {
                    self.shutdown_seen.store(true, Ordering::SeqCst);
                    self.shutdown_entered.notify_one();
                    tokio::time::sleep(self.shutdown_delay).await;
                },
                Event::McpServerExited { .. } if self.park_exited => {
                    let _guard = DropFlag(Arc::clone(&self.exited_dropped));
                    self.exited_seen.store(true, Ordering::SeqCst);
                    self.exited_entered.notify_one();
                    self.exited_release.notified().await;
                    if self.finalized.load(Ordering::SeqCst) {
                        self.late_after_finalize.fetch_add(1, Ordering::SeqCst);
                    }
                },
                _ => {},
            }
            self.events.record(event).await;
        }
    }

    impl StalledDrainSink {
        fn new(shutdown_delay: Duration, park_exited: bool) -> Arc<Self> {
            Arc::new(Self {
                events: InMemorySink::new(),
                shutdown_delay,
                shutdown_entered: Notify::new(),
                shutdown_seen: Arc::new(AtomicBool::new(false)),
                park_exited,
                exited_entered: Notify::new(),
                exited_seen: Arc::new(AtomicBool::new(false)),
                exited_release: Notify::new(),
                exited_dropped: Arc::new(AtomicBool::new(false)),
                late_after_finalize: Arc::new(AtomicUsize::new(0)),
                finalized: Arc::new(AtomicBool::new(false)),
            })
        }
    }

    struct CaseASetup {
        files: TwoServerFiles,
        sink: Arc<StalledDrainSink>,
        run: PreparedRun,
    }

    async fn setup_drain_case_a(dir: &Path, pids: &mut PidCleanup) -> CaseASetup {
        let files = TwoServerFiles::new(dir, "case_a", pids);
        let declaration = files.plan(pids.script(), &[], &[("FAKE_HANG_TOOLS_LIST", "1")]);
        let spec = PipelineSpec::from_plan_value(declaration.clone(), &[]).unwrap();
        let seed_tape = dir.join("case_a_seed.ndjson");
        let run_id = new_run_id();
        write_empty_seed(&seed_tape, &spec, &run_id).await;
        let sink = StalledDrainSink::new(Duration::from_secs(10), false);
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
        CaseASetup { files, sink, run }
    }

    fn assert_case_a_bounds(
        sink: &StalledDrainSink,
        t_shutdown_entered: &std::sync::OnceLock<Instant>,
        t_before_drain: &std::sync::OnceLock<Instant>,
    ) {
        assert!(
            sink.shutdown_seen.load(Ordering::SeqCst),
            "McpServerShuttingDown was never entered"
        );
        let t_shutdown = *t_shutdown_entered
            .get()
            .expect("before_terminal did not observe McpServerShuttingDown");
        let t_before = *t_before_drain
            .get()
            .expect("before_terminal did not finish before drain");
        assert!(
            t_shutdown.elapsed() <= SINGLE_DEADLINE_BOUND,
            "single SHUTDOWN_GRACE exceeded from cancellation: {:?}",
            t_shutdown.elapsed()
        );
        assert!(
            t_before.elapsed() <= Duration::from_millis(3800),
            "drain started fresh 5s window after before_terminal: {:?}",
            t_before.elapsed()
        );
    }

    async fn run_drain_case_a(dir: &Path, pids: &mut PidCleanup) {
        let setup = setup_drain_case_a(dir, pids).await;
        let (calls_tx, calls_rx) = mpsc::unbounded_channel();
        let (reply_tx, _reply_rx) = mpsc::unbounded_channel();
        let (_, run_signal) = cancel_pair();
        let t_shutdown_entered = Arc::new(std::sync::OnceLock::new());
        let t_before_drain = Arc::new(std::sync::OnceLock::new());
        let sink_bt = setup.sink.clone();
        let t_shutdown_bt = Arc::clone(&t_shutdown_entered);
        let t_before_bt = Arc::clone(&t_before_drain);
        let mut fut = std::pin::pin!(setup.run.run_with_drain(
            &run_signal,
            ManagedHooks {
                before_run_started: || Ok(()),
                start: |_| Ok(ScriptRun::external(calls_rx)),
                stop: || {},
                before_terminal: move || async move {
                    timeout(WAIT, sink_bt.shutdown_entered.notified())
                        .await
                        .expect("McpServerShuttingDown did not start before before_terminal");
                    let _ = t_shutdown_bt.set(Instant::now());
                    tokio::time::sleep(Duration::from_millis(2500)).await;
                    let _ = t_before_bt.set(Instant::now());
                },
            },
        ));
        send_agent_call(
            &calls_tx,
            1,
            json!({"prompt": "hi"}),
            &reply_tx,
            CallControls::default(),
        );
        tokio::select! {
            res = &mut fut => panic!("run exited before beta blocked: {res:?}"),
            () = wait_for_file(&setup.files.beta_ready, WAIT) => {},
        }
        let _ = (
            wait_for_pid(&setup.files.alpha_pid, WAIT).await,
            wait_for_pid(&setup.files.beta_pid, WAIT).await,
        );
        calls_tx.send(ScriptEvent::Finished(Ok(None))).unwrap();
        timeout(WAIT, fut)
            .await
            .expect("single SHUTDOWN_GRACE exceeded in case (a)");
        assert_case_a_bounds(&setup.sink, &t_shutdown_entered, &t_before_drain);
        setup
            .files
            .wait_all_dead(pids.script(), Duration::from_secs(2))
            .await;
    }

    fn before_sync_finalize_probe(
        exited_dropped: &Arc<AtomicBool>,
        finalized: &Arc<AtomicBool>,
    ) -> (Arc<AtomicBool>, Arc<AtomicBool>, TapeIoHooks) {
        let before_sync_ran = Arc::new(AtomicBool::new(false));
        let dropped_before_sync = Arc::new(AtomicBool::new(false));
        let check = Arc::clone(exited_dropped);
        let mark_finalized = Arc::clone(finalized);
        let ran = Arc::clone(&before_sync_ran);
        let seen = Arc::clone(&dropped_before_sync);
        let hooks = TapeIoHooks {
            before_sync: Some(Arc::new(move || {
                mark_finalized.store(true, Ordering::SeqCst);
                ran.store(true, Ordering::SeqCst);
                seen.store(check.load(Ordering::SeqCst), Ordering::SeqCst);
                Ok(())
            })),
            ..TapeIoHooks::default()
        };
        (before_sync_ran, dropped_before_sync, hooks)
    }

    struct CaseBSetup {
        files: TwoServerFiles,
        sink: Arc<StalledDrainSink>,
        before_sync_ran: Arc<AtomicBool>,
        dropped_before_sync: Arc<AtomicBool>,
        run: PreparedRun,
    }

    async fn setup_drain_case_b(dir: &Path, pids: &mut PidCleanup) -> CaseBSetup {
        let files = TwoServerFiles::new(dir, "case_b", pids);
        let declaration = files.plan(
            pids.script(),
            &[("FAKE_IGNORE_SIGTERM", "1")],
            &[("FAKE_HANG_TOOLS_LIST", "1")],
        );
        let spec = PipelineSpec::from_plan_value(declaration.clone(), &[]).unwrap();
        let seed_tape = dir.join("case_b_seed.ndjson");
        let rec_tape = dir.join("case_b_rec.ndjson");
        let run_id = new_run_id();
        write_empty_seed(&seed_tape, &spec, &run_id).await;
        let sink = StalledDrainSink::new(Duration::ZERO, true);
        let (before_sync_ran, dropped_before_sync, hooks) =
            before_sync_finalize_probe(&sink.exited_dropped, &sink.finalized);
        let recorder =
            create_recorder_with_hooks(&rec_tape, &spec, &run_id, sink.clone(), hooks).await;
        let run = start_prepared(StartParams {
            declaration,
            sink: sink.clone(),
            redactor: Arc::default(),
            transport: Arc::new(ScriptedTransport::new(vec![])),
            run_id,
            tape: ScriptTape {
                recorder: Some(recorder),
                replay: Some(ReplayTape::load(&seed_tape, OnMiss::GoLive).unwrap()),
            },
            max_parallel: 2,
        })
        .await;
        CaseBSetup {
            files,
            sink,
            before_sync_ran,
            dropped_before_sync,
            run,
        }
    }

    // End-to-end check at the PreparedRun boundary; WU-1's unit test inside
    // `deferred_mcp.rs` additionally tests `handle.abort()` directly against a
    // `pending::<()>()` init task.
    async fn run_drain_case_b(dir: &Path, pids: &mut PidCleanup) {
        let setup = setup_drain_case_b(dir, pids).await;
        let (calls_tx, calls_rx) = mpsc::unbounded_channel();
        let (reply_tx, _reply_rx) = mpsc::unbounded_channel();
        let (_, signal) = cancel_pair();
        let mut fut = std::pin::pin!(setup.run.run_with(
            |_| Ok(ScriptRun::external(calls_rx)),
            &signal,
            || {},
        ));
        send_agent_call(
            &calls_tx,
            1,
            json!({"prompt": "hi"}),
            &reply_tx,
            CallControls::default(),
        );
        tokio::select! {
            res = &mut fut => panic!("run exited before beta blocked: {res:?}"),
            () = wait_for_file(&setup.files.beta_ready, WAIT) => {},
        }
        let _ = (
            wait_for_pid(&setup.files.alpha_pid, WAIT).await,
            wait_for_pid(&setup.files.beta_pid, WAIT).await,
        );
        let drain_started = Instant::now();
        calls_tx.send(ScriptEvent::Finished(Ok(None))).unwrap();
        tokio::select! {
            res = &mut fut => panic!("run exited before McpServerExited parked: {res:?}"),
            entered = timeout(WAIT, setup.sink.exited_entered.notified()) => entered.unwrap(),
        }
        let done = timeout(GRACE_BOUND, fut)
            .await
            .expect("drain cut parked McpServerExited within SHUTDOWN_GRACE");
        assert!(drain_started.elapsed() <= SINGLE_DEADLINE_BOUND);
        assert!(done.recording_error.is_none());
        setup.sink.exited_release.notify_waiters();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(setup.sink.exited_seen.load(Ordering::SeqCst));
        assert!(setup.before_sync_ran.load(Ordering::SeqCst));
        assert!(
            setup.dropped_before_sync.load(Ordering::SeqCst),
            "parked McpServerExited future was not unwound before finish_recording"
        );
        assert_eq!(setup.sink.late_after_finalize.load(Ordering::SeqCst), 0);
        setup
            .files
            .wait_all_dead(pids.script(), Duration::from_secs(2))
            .await;
    }

    #[tokio::test]
    async fn deferred_mcp_drain_single_deadline_and_abort_before_tape_finalization() {
        let dir = tempfile::tempdir().unwrap();
        let mut pids = PidCleanup::new(dir.path());
        Box::pin(run_drain_case_a(dir.path(), &mut pids)).await;
        Box::pin(run_drain_case_b(dir.path(), &mut pids)).await;
        pids.disarm();
    }

    fn hanging_mcp_plan(script: &Path, spawns: &Path, pid_file: &Path, ready: &Path) -> Value {
        json!({
            "budget": {"max_agent_calls": 2, "timeout_secs": 30},
            "agents": {"worker": mcp_agent(&["mcp.fixture.*"], 0)},
            "mcp_servers": {
                "fixture": mcp_server_cfg(
                    script,
                    &[
                        ("FAKE_SPAWN_LOG", spawns),
                        ("FAKE_PID_FILE", pid_file),
                        ("FAKE_TOOLS_LIST_READY", ready),
                    ],
                    &[("FAKE_HANG_TOOLS_LIST", "1")],
                ),
            },
        })
    }

    async fn setup_hanging_resume(
        dir: &Path,
        pids: &mut PidCleanup,
    ) -> (PreparedRun, Value, PathBuf, PathBuf) {
        let spawns = dir.join("spawns.log");
        let pid_file = pids.watch(dir.join("server.pid"));
        let ready = dir.join("tools_list.ready");
        let declaration = hanging_mcp_plan(pids.script(), &spawns, &pid_file, &ready);
        let spec = PipelineSpec::from_plan_value(declaration.clone(), &[]).unwrap();
        let seed_tape = dir.join("seed.ndjson");
        let run_id = new_run_id();
        write_empty_seed(&seed_tape, &spec, &run_id).await;
        let run = start_prepared(StartParams {
            declaration: declaration.clone(),
            sink: Arc::new(InMemorySink::new()),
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
        (run, declaration, pid_file, ready)
    }

    #[tokio::test]
    async fn deferred_mcp_cancels_startup_before_before_terminal_hook() {
        let dir = tempfile::tempdir().unwrap();
        let mut pids = PidCleanup::new(dir.path());
        let (run, _, pid_file, ready) = setup_hanging_resume(dir.path(), &mut pids).await;
        let (calls_tx, calls_rx) = mpsc::unbounded_channel();
        let (reply_tx, _reply_rx) = mpsc::unbounded_channel();
        let (_, run_signal) = cancel_pair();
        let bt_entered = Arc::new(Notify::new());
        let bt_release = Arc::new(Notify::new());
        let bt_entered_hook = Arc::clone(&bt_entered);
        let bt_release_hook = Arc::clone(&bt_release);

        let mut fut = std::pin::pin!(run.run_with_drain(
            &run_signal,
            ManagedHooks {
                before_run_started: || Ok(()),
                start: |_| Ok(ScriptRun::external(calls_rx)),
                stop: || {},
                before_terminal: move || async move {
                    bt_entered_hook.notify_one();
                    bt_release_hook.notified().await;
                },
            },
        ));
        calls_tx
            .send(ScriptEvent::Call(external_agent_call(
                1,
                1,
                json!({"prompt": "hi"}),
                &reply_tx,
                CallControls::default(),
            )))
            .unwrap();
        tokio::select! {
            res = &mut fut => panic!("run exited before handshake blocked: {res:?}"),
            () = wait_for_file(&ready, WAIT) => {},
        }
        let _ = wait_for_pid(&pid_file, WAIT).await;
        calls_tx
            .send(ScriptEvent::Finished(Err(ScriptError::Cancelled)))
            .unwrap();
        tokio::select! {
            res = &mut fut => panic!("run exited before before_terminal parked: {res:?}"),
            entered = timeout(WAIT, bt_entered.notified()) => entered.unwrap(),
        }
        // Server must be cancelled and exit WHILE before_terminal is still blocked!
        wait_all_pids_dead(&pid_file, pids.script(), true, GRACE_BOUND).await;
        bt_release.notify_one();
        let done = timeout(WAIT, fut).await.unwrap();
        assert_eq!(done.interrupt_stage, Some(InterruptStage::DuringScript));
        wait_all_pids_dead(&pid_file, pids.script(), true, Duration::from_secs(2)).await;
        pids.disarm();
    }

    #[tokio::test]
    async fn deferred_mcp_dropping_run_future_mid_handshake_terminates_child_within_grace() {
        let dir = tempfile::tempdir().unwrap();
        let mut pids = PidCleanup::new(dir.path());
        let (run, declaration, pid_file, ready) = setup_hanging_resume(dir.path(), &mut pids).await;
        let script = vm(
            dir.path(),
            &declaration,
            "return (await ctx.agent.worker('go')).text;",
        )
        .await;
        let (_, signal) = cancel_pair();
        let mut fut = Box::pin(run.run(&script, &signal));
        tokio::select! {
            res = &mut fut => panic!("run exited before handshake blocked: {res:?}"),
            () = wait_for_file(&ready, WAIT) => {},
        }
        let _ = wait_for_pid(&pid_file, WAIT).await;
        let dropped_at = Instant::now();
        drop(fut);
        wait_all_pids_dead(&pid_file, pids.script(), true, GRACE_BOUND).await;
        pids.disarm();
        assert!(dropped_at.elapsed() <= GRACE_BOUND);
    }
}
