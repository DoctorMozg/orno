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
