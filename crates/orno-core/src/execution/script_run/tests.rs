use std::num::NonZeroU64;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tempfile::TempDir;

use super::*;
use crate::agent::loop_agent::{LoopAgent, LoopAgentConfig};
use crate::error::{AgentError, LlmError, NodeError};
use crate::events::{GitEventSink, InMemorySink};
use crate::llm::{LlmRequest, LlmResponse, LlmTransport, Usage};
use crate::node::{
    AgentExecutor, MergeDeps, MergeExecutor, NodeExecutor, NodeRequest, NodeResponse,
    ShellExecutor, WorktreeExecutor,
};
use crate::script::{CallRequest, ExternalReply, ExternalSettlement, ScriptLimits};
use crate::tool::SubagentHandler;
use crate::util::read_tape;

type Reply = Box<dyn Fn(&LlmRequest) -> Result<LlmResponse, LlmError> + Send + Sync>;

/// Answers every request through `reply` and keeps what it was asked.
pub(super) struct FakeTransport {
    seen: Mutex<Vec<LlmRequest>>,
    reply: Reply,
}

impl FakeTransport {
    pub(super) fn new(
        reply: impl Fn(&LlmRequest) -> Result<LlmResponse, LlmError> + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            seen: Mutex::new(Vec::new()),
            reply: Box::new(reply),
        })
    }

    /// Echoes the prompt back, charging 10 + 5 tokens a call.
    pub(super) fn echo() -> Arc<Self> {
        Self::new(|req| Ok(text_reply(&format!("echo: {}", req.prompt))))
    }

    pub(super) fn prompts(&self) -> Vec<String> {
        let seen = self.seen.lock().expect("lock");
        seen.iter().map(|r| r.prompt.to_string()).collect()
    }

    /// The `messages` of every request, as JSON.
    pub(super) fn messages(&self) -> Vec<Value> {
        let seen = self.seen.lock().expect("lock");
        seen.iter().map(|r| json!(r.messages.as_slice())).collect()
    }

    fn systems(&self) -> Vec<Option<String>> {
        let seen = self.seen.lock().expect("lock");
        seen.iter()
            .map(|r| r.system.as_ref().map(ToString::to_string))
            .collect()
    }
}

#[async_trait::async_trait]
impl LlmTransport for FakeTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        let answer = (self.reply)(&req);
        self.seen.lock().expect("lock").push(req);
        answer
    }
}

pub(super) fn text_reply(text: &str) -> LlmResponse {
    LlmResponse {
        content: text.to_string(),
        finish_reason: Some("stop".to_string()),
        usage: Some(Usage {
            input_tokens: 10,
            output_tokens: 5,
            total_tokens: 15,
            ..Default::default()
        }),
        ..LlmResponse::default()
    }
}

fn agent_cfg(system: Option<&str>) -> Value {
    let mut cfg = json!({
        "model": "m",
        "provider": "openai",
        "allowed_tools": [],
        "policy": {
            "max_iterations": 1,
            "max_total_tokens": 1000,
            "max_tool_calls": 0,
            "max_subagent_depth": 0,
            "allow_mutations": false,
            "allow_network": false,
            "max_parse_retries": 0,
        },
    });
    if let Some(system) = system {
        cfg["system"] = json!(system);
    }
    cfg
}

pub(super) fn spec_json(budget: &Value) -> Value {
    json!({
        "budget": budget,
        "agents": { "lens": agent_cfg(Some("be brief")) },
        "commands": {
            "echo": { "argv": ["echo"] },
            "fail": { "argv": ["sh", "-c", "echo oops >&2; exit 3"] },
        },
    })
}

pub(super) fn fixture_id(id: u32) -> NonZeroU64 {
    NonZeroU64::new(u64::from(id)).expect("positive fixture ID")
}

pub(super) fn budget(max_agent_calls: u32, timeout_secs: u64) -> Value {
    json!({ "max_agent_calls": max_agent_calls, "timeout_secs": timeout_secs })
}

pub(super) const CONTACT_CANARY: &str = "fixture-contact@example.invalid";
pub(super) const FIELD_CANARY: &str = "opaque-host-fixture";
pub(super) const FAILURE_CANARY: &str = "opaque-error-fixture";

pub(super) fn email_pii(action: &str) -> Value {
    json!({ "recognizers": [{ "kind": "email", "id": "contact", "action": action }] })
}

// Isolate the script host boundary from the agent loop's own privacy checks.
pub(super) struct AgentHostFixture;

#[async_trait::async_trait]
impl NodeExecutor for AgentHostFixture {
    async fn execute(
        &self,
        _run_id: &str,
        id: &str,
        req: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        let NodeRequest::Agent(request) = req else {
            panic!("expected an agent request");
        };
        if request.initial_prompt == "fail" {
            return Err(NodeError::Execution {
                id: id.to_string(),
                source: Box::new(std::io::Error::other(format!(
                    "host rejected {FAILURE_CANARY}"
                ))),
            });
        }
        Ok(NodeResponse {
            node_id: id.to_string(),
            output: json!({
                "output": "visible answer",
                "json": { "privateContact": FIELD_CANARY, "public": "kept" },
                "finish_reason": "stop",
                "total_usage": { "input_tokens": 0, "output_tokens": 0 },
            }),
        })
    }
}

pub(super) struct Script {
    pub(super) dir: TempDir,
    pub(super) vm: ScriptVm,
    pub(super) spec: PipelineSpec,
}

pub(super) fn script(spec: &Value, run_body: &str) -> Script {
    let dir = TempDir::new().expect("tempdir");
    let source = format!(
        "export function plan() {{ return {spec}; }}\n\
         export async function run(ctx) {{ {run_body} }}\n"
    );
    let path = dir.path().join("pipeline.js");
    std::fs::write(&path, source).expect("write script");
    let vm = ScriptVm::load(&path, &ScriptLimits::default()).expect("script loads");
    let plan = vm.plan(BTreeMap::new()).expect("plan() runs");
    let spec = PipelineSpec::from_plan_value(plan, &[]).expect("valid spec");
    Script { dir, vm, spec }
}

pub(super) struct Finished {
    pub(super) outcome: ScriptRunOutcome,
    pub(super) events: Vec<Value>,
}

/// Run the script with `max_parallel` calls at a time and return the
/// outcome plus the event stream, each envelope's timestamp blanked.
pub(super) async fn run_script(
    script: &Script,
    transport: Arc<FakeTransport>,
    max_parallel: usize,
) -> Finished {
    run_script_with(script, transport, max_parallel, TapeSetup::default()).await
}

/// Optional parts of a script run fixture.
#[derive(Default)]
pub(super) struct TapeSetup {
    pub(super) record_to: Option<std::path::PathBuf>,
    pub(super) replay: Option<ReplayTape>,
    pub(super) redactor: Option<Arc<Redactor>>,
    pub(super) bwrap: Option<Arc<dyn crate::sandbox::SandboxBackend>>,
    pub(super) agent_executor: Option<Arc<dyn NodeExecutor>>,
    pub(super) shell_executor: Option<Arc<dyn NodeExecutor>>,
    pub(super) merge_shell_executor: Option<Arc<dyn NodeExecutor>>,
    /// Registers a worktree executor over this repository.
    pub(super) repo: Option<std::path::PathBuf>,
    /// Gives agents the builtin tools; without it they can only converse.
    pub(super) builtin_tools: bool,
    /// Starts the run's wall clock earlier than the run itself.
    pub(super) started_at: Option<Instant>,
}

pub(super) async fn test_recorder(
    path: &std::path::Path,
    inner: Arc<InMemorySink>,
) -> Arc<TapeRecorder> {
    let header = TapeHeader {
        format_version: TAPE_FORMAT_VERSION,
        host: TapeHost::Cli,
        workflow: None,
        script: Some(ScriptRef {
            path: "pipeline.js".to_string(),
            blake3: "0".repeat(64),
        }),
        run_id: "run_test".to_string(),
        clock_ms: 1_700_000_000_000.0,
        env: BTreeMap::new(),
        policy_digest: None,
        refused: None,
    };
    TapeRecorder::create(path, header, inner)
        .await
        .expect("recording is created")
}

fn test_registry(
    transport: Arc<FakeTransport>,
    sink: &Arc<dyn EventSink>,
    setup: &TapeSetup,
    spec: &PipelineSpec,
) -> NodeRegistry {
    let mut registry = NodeRegistry::new();
    let shell = Arc::new(ShellExecutor::default().with_sandbox(setup.bwrap.clone()));
    let shell_executor = setup
        .shell_executor
        .clone()
        .unwrap_or_else(|| shell.clone());
    registry.register("shell", shell_executor);
    let agent = setup.agent_executor.clone().unwrap_or_else(|| {
        Arc::new(test_agent_executor(
            transport,
            sink,
            setup.builtin_tools,
            spec,
        ))
    });
    registry.register("agent", agent);
    if let Some(repo) = setup.repo.clone() {
        let redactor = setup.redactor.clone().unwrap_or_default();
        let git_sink = Arc::new(GitEventSink::new(
            Arc::clone(sink),
            spec.middleware.resolve(None),
            redactor.clone(),
        ));
        let worktrees = Arc::new(WorktreeExecutor::new(repo, git_sink.clone()));
        registry.register("worktree", worktrees.clone());
        registry.register_workspace_provider(worktrees.clone());
        if let Some(git) = &spec.git {
            let merge = MergeExecutor::new(MergeDeps {
                worktrees,
                shell: setup.merge_shell_executor.clone().unwrap_or(shell),
                sink: git_sink,
                redactor,
                git: git.clone(),
                max_output_bytes: 2048,
            })
            .expect("merge globs compile");
            registry.register("merge", Arc::new(merge));
        }
    }
    registry
}

// U11 grouped repair 1 test region
fn test_agent_executor(
    transport: Arc<FakeTransport>,
    sink: &Arc<dyn EventSink>,
    builtin_tools: bool,
    spec: &PipelineSpec,
) -> AgentExecutor {
    let tools = if builtin_tools {
        crate::tool::builtin_handlers(&Arc::new(Redactor::default()), 2048, None)
    } else {
        Vec::new()
    };
    let (agent, middleware) = test_loop_agent(transport, sink, spec, tools);
    AgentExecutor::from_agent(agent).with_middleware(middleware)
}

fn test_loop_agent(
    transport: Arc<FakeTransport>,
    sink: &Arc<dyn EventSink>,
    spec: &PipelineSpec,
    tools: Vec<Arc<dyn crate::tool::ToolHandler>>,
) -> (Arc<LoopAgent>, BTreeMap<String, Arc<ResolvedMiddleware>>) {
    let middleware: BTreeMap<_, _> = spec
        .agents
        .iter()
        .map(|(name, config)| {
            let resolved = spec.middleware.resolve(Some(&config.middleware));
            (name.clone(), Arc::new(resolved))
        })
        .collect();
    let agent = Arc::<LoopAgent>::new_cyclic(|parent| {
        let mut tools = tools;
        for (name, config) in &spec.agents {
            tools.push(Arc::new(
                SubagentHandler::new(
                    format!("subagent.{name}"),
                    name.clone(),
                    config.clone(),
                    parent.clone(),
                    sink.clone(),
                )
                .with_middleware(Arc::clone(&middleware[name])),
            ));
        }
        LoopAgent::new(LoopAgentConfig {
            transport,
            sink: Arc::clone(sink),
            redactor: Arc::new(Redactor::default()),
            body_excerpt_max_bytes: 2048,
            tools,
        })
    });
    (agent, middleware)
}

pub(super) async fn run_script_with(
    script: &Script,
    transport: Arc<FakeTransport>,
    max_parallel: usize,
    setup: TapeSetup,
) -> Finished {
    let config = RunnerConfig {
        max_parallel_calls: max_parallel,
        ..RunnerConfig::default()
    };
    let (run, inputs) = TestRun::new(script, transport, config, setup).await;
    let outcome = run.runner.run(&script.vm, inputs).await;
    run.finish(script, outcome).await
}

/// One run's sink, recorder and runner built from a `TapeSetup`; the VM and SDK-bridge
/// fixtures share it so both honor every setup field the same way.
struct TestRun {
    memory: Arc<InMemorySink>,
    recorder: Option<Arc<TapeRecorder>>,
    runner: ScriptRunner,
}

impl TestRun {
    async fn new(
        script: &Script,
        transport: Arc<FakeTransport>,
        config: RunnerConfig,
        setup: TapeSetup,
    ) -> (Self, ScriptRunInputs) {
        let memory = Arc::new(InMemorySink::new());
        let recorder = match setup.record_to.as_deref() {
            Some(path) => Some(test_recorder(path, memory.clone()).await),
            None => None,
        };
        let sink: Arc<dyn EventSink> = match &recorder {
            Some(recorder) => recorder.clone(),
            None => memory.clone(),
        };
        let registry = test_registry(transport, &sink, &setup, &script.spec);
        let redactor = setup.redactor.unwrap_or_default();
        let runner = ScriptRunner::new(sink, Arc::new(registry), redactor, config);
        let inputs = ScriptRunInputs {
            run_id: "run_test".to_string(),
            spec: Arc::new(script.spec.clone()),
            env: BTreeMap::new(),
            clock_ms: 1_700_000_000_000.0,
            plan_value: script.spec.to_plan_value().expect("spec serializes"),
            tape: ScriptTape {
                recorder: recorder.clone(),
                replay: setup.replay,
            },
            started_at: setup.started_at.unwrap_or_else(Instant::now),
        };
        let run = Self {
            memory,
            recorder,
            runner,
        };
        (run, inputs)
    }

    async fn finish(&self, script: &Script, outcome: ScriptRunOutcome) -> Finished {
        if let Some(recorder) = &self.recorder {
            recorder.finish().await.expect("recording is written");
        }
        let events = normalized(&self.memory, script);
        Finished { outcome, events }
    }
}

/// The recorded envelopes with each timestamp blanked and the script's
/// per-test tempdir, which shows in stack traces, masked.
fn normalized(sink: &InMemorySink, script: &Script) -> Vec<Value> {
    let dir = script.dir.path().display().to_string();
    sink.snapshot()
        .into_iter()
        .map(|envelope| {
            let mut value = serde_json::to_value(envelope).expect("envelope serializes");
            value["timestamp"] = json!("<timestamp>");
            value.sort_all_objects();
            let text = value.to_string().replace(&dir, "<dir>");
            serde_json::from_str(&text).expect("still JSON")
        })
        .collect()
}

/// The events without `run_finished.kept_worktrees`, which reports what one
/// run left on disk; a replay creates nothing, so it never lists any.
pub(super) fn without_kept_worktrees(events: &[Value]) -> Vec<Value> {
    events
        .iter()
        .cloned()
        .map(|mut envelope| {
            if let Some(event) = envelope["event"].as_object_mut() {
                event.remove("kept_worktrees");
            }
            envelope
        })
        .collect()
}

/// The events with `run_started.orno_version` masked, so a version bump does not churn
/// snapshots; `run_started_carries_the_orno_core_version` pins the real value.
fn with_redacted_orno_version(events: &[Value]) -> Vec<Value> {
    events
        .iter()
        .cloned()
        .map(|mut envelope| {
            if let Some(version) = envelope["event"].get_mut("orno_version") {
                *version = json!("[orno_version]");
            }
            envelope
        })
        .collect()
}

fn event_types(done: &Finished) -> Vec<(String, String)> {
    done.events
        .iter()
        .map(|e| {
            (
                e["event"]["type"].as_str().unwrap_or_default().to_string(),
                e["event"]["node_id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string(),
            )
        })
        .collect()
}

#[tokio::test]
async fn sequential_calls_stream_in_order() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "const a = await ctx.cmd.echo([\"hi\"]);\n\
         const b = await ctx.agent.lens(`saw ${a.stdout.trim()}`);\n\
         return { out: b.text, usage: b.usage };",
    );

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    insta::assert_yaml_snapshot!(with_redacted_orno_version(&done.events));
}

#[tokio::test]
async fn promise_all_fans_out_with_ids_in_call_order() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "const r = await Promise.all([ctx.agent.lens(\"a\"), ctx.agent.lens(\"b\")]);\n\
         return r.map((x) => x.text);",
    );

    let done = run_script(&s, FakeTransport::echo(), 1).await;

    assert_eq!(done.outcome.output, Some(json!(["echo: a", "echo: b"])));
    insta::assert_yaml_snapshot!(with_redacted_orno_version(&done.events));
}

#[tokio::test]
async fn fan_out_runs_calls_at_the_same_time() {
    let s = script(
        &spec_json(&json!({ "max_agent_calls": 4, "max_cmd_calls": 4, "timeout_secs": 30 })),
        "const t = Date.now();\n\
         await Promise.all([ctx.cmd.sleepy(), ctx.cmd.sleepy()]);\n\
         return true;",
    );
    // A spec with a command that sleeps, patched in beside the shared one.
    let mut spec = s.spec.clone();
    spec.commands.insert(
        "sleepy".to_string(),
        serde_json::from_value(json!({ "argv": ["sleep", "0.5"] })).expect("command"),
    );
    let s = Script { spec, ..s };

    let started = std::time::Instant::now();
    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert!(
        started.elapsed() < Duration::from_millis(900),
        "two 0.5s calls took {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn a_loop_feeds_each_answer_into_the_next_prompt() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "let text = \"draft\";\n\
         for (let i = 0; i < 3; i++) { text = (await ctx.agent.lens(`fix: ${text}`)).text; }\n\
         return text;",
    );
    let transport = FakeTransport::echo();

    let done = run_script(&s, transport.clone(), 4).await;

    assert_eq!(
        transport.prompts(),
        [
            "fix: draft",
            "fix: echo: fix: draft",
            "fix: echo: fix: echo: fix: draft"
        ]
    );
    insta::assert_yaml_snapshot!(with_redacted_orno_version(&done.events));
}

#[tokio::test]
async fn a_caught_agent_failure_leaves_the_run_ok() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "try { await ctx.agent.lens(\"x\"); } catch (e) { \
         return { name: e.name, kind: e.kind, isError: e instanceof Error }; }",
    );
    let transport = FakeTransport::new(|_| {
        Err(LlmError::AuthFailed {
            provider: "openai".to_string(),
        })
    });

    let done = run_script(&s, transport, 4).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(done.outcome.failed_nodes, ["lens#1"]);
    let output = done.outcome.output.clone().expect("output");
    assert_eq!(output["name"], "OrnoError");
    assert_eq!(output["isError"], true);
    insta::assert_yaml_snapshot!(with_redacted_orno_version(&done.events));
}

#[tokio::test]
async fn settled_rejections_name_their_node_and_reason_code() {
    let mut spec = spec_json(&budget(4, 30));
    spec["agents"]["lens"]["policy"]["max_tool_calls"] = json!(1);
    let s = script(
        &spec,
        "const all = await Promise.allSettled([ctx.agent.lens(\"a\"), ctx.agent.lens(\"b\")]);\n\
         return all.map((r) => ({ node_id: r.reason.node_id, kind: r.reason.kind, \
         reason_code: r.reason.reason_code, tool_name: r.reason.tool_name }));",
    );
    let transport = FakeTransport::new(|_| {
        let mut reply = text_reply("");
        reply.finish_reason = Some("tool_calls".to_string());
        reply.tool_calls = vec![crate::llm::OrnoChatToolCall {
            call_id: "c1".into(),
            fn_name: "Nope".into(),
            fn_arguments: json!({}),
        }];
        Ok(reply)
    });

    let done = run_script(&s, transport, 4).await;

    let rejection = |node_id: &str| {
        json!({ "node_id": node_id, "kind": "tool_denied",
                "reason_code": "not_listed", "tool_name": "Nope" })
    };
    assert_eq!(
        done.outcome.output,
        Some(json!([rejection("lens#1"), rejection("lens#2")]))
    );
}

#[tokio::test]
async fn orno_error_kind_names_the_node_failure() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "try { await ctx.agent.lens(\"x\"); } catch (e) { return e.kind; }",
    );
    let transport = FakeTransport::new(|_| Err(LlmError::Rejected("nope".to_string())));

    let done = run_script(&s, transport, 4).await;

    assert_eq!(done.outcome.output, Some(json!("executor_error")));
}

#[tokio::test]
async fn a_failing_command_resolves_with_its_exit_code() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "const r = await ctx.cmd.fail(); return r;",
    );

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(done.outcome.failed_nodes, ["fail#1"]);
    let output = done.outcome.output.clone().expect("output");
    assert_eq!(output["ok"], false);
    assert_eq!(output["exit_code"], 3);
    assert_eq!(output["stderr"], "oops\n");
    insta::assert_yaml_snapshot!(with_redacted_orno_version(&done.events));
}

#[derive(Default)]
pub(super) struct GenericOnlyShell {
    pub(super) calls: AtomicUsize,
}

#[async_trait::async_trait]
impl NodeExecutor for GenericOnlyShell {
    async fn execute(
        &self,
        _run_id: &str,
        id: &str,
        request: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        assert!(matches!(request, NodeRequest::Shell(_)));
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(NodeResponse {
            node_id: id.to_string(),
            output: json!({
                "stdout": "generic shell success",
                "stderr": "",
                "exit_code": 0,
                "signal": null,
                "timed_out": false,
            }),
        })
    }
}

#[tokio::test]
async fn registry_command_refuses_an_executor_without_typed_shell_support() {
    let shell = Arc::new(GenericOnlyShell::default());
    let s = script(
        &spec_json(&budget(1, 30)),
        "try { await ctx.cmd.echo(); return 'resolved'; }
         catch (error) { return error.kind; }",
    );

    let done = run_script_with(
        &s,
        FakeTransport::echo(),
        1,
        TapeSetup {
            shell_executor: Some(shell.clone()),
            ..TapeSetup::default()
        },
    )
    .await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(done.outcome.output, Some(json!("executor_error")));
    assert_eq!(done.outcome.failed_nodes, ["echo#1"]);
    assert_eq!(shell.calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn a_throw_fails_the_run_with_message_and_stack() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "await ctx.cmd.echo([\"before\"]); throw new Error(\"boom\");",
    );

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(!done.outcome.ok);
    match &done.outcome.error {
        Some(RunFailure::Exception { message, .. }) => {
            assert!(message.contains("boom"), "{message}");
        },
        other => panic!("expected an exception, got {other:?}"),
    }
    insta::assert_yaml_snapshot!(with_redacted_orno_version(&done.events));
}

#[tokio::test]
async fn too_many_agent_calls_end_the_run() {
    let s = script(
        &spec_json(&budget(1, 30)),
        "await ctx.agent.lens(\"one\"); await ctx.agent.lens(\"two\"); return \"unreachable\";",
    );
    let transport = FakeTransport::echo();

    let done = run_script(&s, transport.clone(), 4).await;

    assert!(!done.outcome.ok);
    assert!(matches!(
        done.outcome.error,
        Some(RunFailure::BudgetExceeded {
            budget_kind: BudgetKind::AgentCalls
        })
    ));
    assert_eq!(transport.prompts(), ["one"], "the second call never starts");
    insta::assert_yaml_snapshot!(with_redacted_orno_version(&done.events));
}

#[tokio::test]
async fn too_many_command_calls_end_the_run() {
    let s = script(
        &spec_json(&json!({ "max_agent_calls": 1, "max_cmd_calls": 1, "timeout_secs": 30 })),
        "await ctx.cmd.echo(); await ctx.cmd.echo(); return 1;",
    );

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(matches!(
        done.outcome.error,
        Some(RunFailure::BudgetExceeded {
            budget_kind: BudgetKind::CmdCalls
        })
    ));
}

#[tokio::test]
async fn the_token_budget_spans_calls() {
    let s = script(
        &spec_json(&json!({ "max_agent_calls": 5, "max_total_tokens": 20, "timeout_secs": 30 })),
        "await ctx.agent.lens(\"one\"); await ctx.agent.lens(\"two\"); return 1;",
    );

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(!done.outcome.ok, "{:?}", done.outcome);
    assert!(
        matches!(
            done.outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::Tokens
            })
        ),
        "{:?}",
        done.outcome.error
    );
}

#[tokio::test]
async fn an_endless_loop_hits_the_wall_clock_limit() {
    let s = script(&spec_json(&budget(1, 1)), "while (true) {}");

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(matches!(
        done.outcome.error,
        Some(RunFailure::BudgetExceeded {
            budget_kind: BudgetKind::WallClock
        })
    ));
    insta::assert_yaml_snapshot!(with_redacted_orno_version(&done.events));
}

#[tokio::test]
async fn time_spent_before_the_script_counts_against_the_wall_clock() {
    let s = script(&spec_json(&budget(1, 5)), "return 1;");
    let setup = TapeSetup {
        started_at: Instant::now().checked_sub(Duration::from_secs(6)),
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, FakeTransport::echo(), 4, setup).await;

    assert!(
        matches!(
            done.outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::WallClock
            })
        ),
        "{:?}",
        done.outcome.error
    );
}

#[tokio::test]
async fn an_unknown_agent_is_a_type_error_at_the_call() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "try { await ctx.agent.nobody(\"x\"); } catch (e) { return e.name; }",
    );

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert_eq!(done.outcome.output, Some(json!("TypeError")));
    assert!(
        done.events
            .iter()
            .all(|e| e["event"]["type"] != "node_started")
    );
}

#[tokio::test]
async fn a_value_json_cannot_hold_fails_the_run() {
    let s = script(&spec_json(&budget(4, 30)), "return { f() {} , n: 1n };");

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(!done.outcome.ok);
    assert!(
        matches!(done.outcome.error, Some(RunFailure::InvalidOutput { .. })),
        "{:?}",
        done.outcome.error
    );
}

#[tokio::test]
async fn template_syntax_in_a_system_prompt_reaches_the_model_verbatim() {
    let mut spec = spec_json(&budget(4, 30));
    spec["agents"]["lens"] = agent_cfg(Some("keep {{ vars.x }} and {% raw %} as written"));
    let s = script(
        &spec,
        "return (await ctx.agent.lens(\"{{ prompt }}\")).text;",
    );
    let transport = FakeTransport::echo();

    let done = run_script(&s, transport.clone(), 4).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(
        transport.systems(),
        [Some(
            "keep {{ vars.x }} and {% raw %} as written".to_string()
        )]
    );
    assert_eq!(transport.prompts(), ["{{ prompt }}"]);
}

const LEGACY_AGENT_INPUT_SCRIPT: &str = r#"
const hex8 = () => Math.floor(Math.random() * 4294967296).toString(16).padStart(8, "0");
const tag = `untrusted-${hex8()}${hex8()}`;
const input = '{"z":[2,"</x>"],"a":"é"}';
const prompt = `review\n\n<${tag}>\n${input}\n</${tag}>`;
const result = await ctx.agent.lens(prompt, { timeout_secs: 5 });
return { prompt, text: result.text };
"#;

const STRUCTURED_AGENT_INPUT_SCRIPT: &str = r#"
return (await ctx.agent.lens("review", { input: { z: [2, "</x>"], a: "é" }, timeout_secs: 5 })).text;
"#;

async fn record_agent_input_fixture(
    script: &Script,
    recording: &std::path::Path,
    expected_hash: Option<&str>,
) -> (Value, Vec<String>, String) {
    let transport = FakeTransport::echo();
    let recorded = run_script_with(
        script,
        transport.clone(),
        1,
        TapeSetup {
            record_to: Some(recording.to_path_buf()),
            ..TapeSetup::default()
        },
    )
    .await;
    assert!(recorded.outcome.ok, "{:?}", recorded.outcome);
    let entry = read_tape::<Value>(recording)
        .expect("read recording")
        .into_iter()
        .find(|line| line["type"] == "call")
        .expect("recorded agent call");
    let recorded_hash = entry["request_hash"]
        .as_str()
        .expect("recorded request hash")
        .to_owned();
    if let Some(expected_hash) = expected_hash {
        assert_eq!(recorded_hash, expected_hash);
    }
    (
        recorded.outcome.output.expect("recorded run output"),
        transport.prompts(),
        recorded_hash,
    )
}

#[tokio::test]
async fn structured_input_no_longer_matches_a_hand_fenced_recording() {
    let mut spec = spec_json(&budget(1, 30));
    // Digests from the prepared implementation before structured input admission.
    for (pii, expected_hash) in [
        (
            json!(false),
            "bffddbfa4c2c3ede16f447a2130e4b60563d44444653b6a9c58407e381033b42",
        ),
        (
            json!({ "fields": [{ "id": "absent", "pointer": "/input/absent", "action": "redact" }] }),
            "dce2a4a8eddd26ff9edeee404c1f53cda7ee0ba1a4a1b3d2f07b3007ba70c96a",
        ),
    ] {
        spec["agents"]["lens"]["middleware"]["pii"] = pii;
        let legacy = script(&spec, LEGACY_AGENT_INPUT_SCRIPT);
        let structured = script(&spec, STRUCTURED_AGENT_INPUT_SCRIPT);
        let recording = legacy.dir.path().join("legacy.ndjson");
        let (recorded_output, legacy_prompts, _) =
            record_agent_input_fixture(&legacy, &recording, Some(expected_hash)).await;
        let legacy_prompt = recorded_output["prompt"]
            .as_str()
            .expect("original JS prompt");
        assert_eq!(legacy_prompts, [legacy_prompt]);

        let structured_tape = structured.dir.path().join("structured.ndjson");
        let (_, structured_prompts, structured_hash) =
            record_agent_input_fixture(&structured, &structured_tape, None).await;
        assert_eq!(structured_prompts, [legacy_prompt]);
        assert_ne!(
            structured_hash, expected_hash,
            "structured input hashes by value, not by its fenced prompt"
        );

        let offline = FakeTransport::echo();
        let replay_script = script(&spec, STRUCTURED_AGENT_INPUT_SCRIPT);
        let replayed = run_script_with(
            &replay_script,
            offline.clone(),
            1,
            TapeSetup {
                replay: Some(
                    ReplayTape::load(&recording, OnMiss::Fail).expect("legacy tape loads"),
                ),
                ..TapeSetup::default()
            },
        )
        .await;
        match &replayed.outcome.error {
            Some(RunFailure::ReplayMiss { node_id, .. }) => assert_eq!(node_id, "lens#1"),
            other => panic!("expected a replay miss at lens#1, got {other:?}"),
        }
        assert!(offline.prompts().is_empty());
    }
}

/// Both PII rows of the hand-fenced pin test; the field pointer matches nothing in the input.
fn structured_input_pii_rows() -> [Value; 2] {
    [
        json!(false),
        json!({ "fields": [{ "id": "absent", "pointer": "/input/absent", "action": "redact" }] }),
    ]
}

#[tokio::test]
async fn structured_input_recording_replays_strictly_offline() {
    let mut spec = spec_json(&budget(1, 30));
    for pii in structured_input_pii_rows() {
        spec["agents"]["lens"]["middleware"]["pii"] = pii.clone();
        let structured = script(&spec, STRUCTURED_AGENT_INPUT_SCRIPT);
        let recording = structured.dir.path().join("structured.ndjson");
        let (recorded_output, recorded_prompts, _) =
            record_agent_input_fixture(&structured, &recording, None).await;
        assert_eq!(recorded_prompts.len(), 1, "{pii}");

        let offline = FakeTransport::echo();
        let replay_script = script(&spec, STRUCTURED_AGENT_INPUT_SCRIPT);
        let replayed = run_script_with(
            &replay_script,
            offline.clone(),
            1,
            TapeSetup {
                replay: Some(
                    ReplayTape::load(&recording, OnMiss::Fail).expect("structured tape loads"),
                ),
                ..TapeSetup::default()
            },
        )
        .await;
        assert!(replayed.outcome.ok, "{pii}: {:?}", replayed.outcome);
        assert_eq!(replayed.outcome.output, Some(recorded_output), "{pii}");
        assert!(offline.prompts().is_empty(), "{pii}");
    }
}

#[tokio::test]
async fn structured_input_recording_writes_the_literal_canonical_hash() {
    let mut spec = spec_json(&budget(1, 30));
    for pii in structured_input_pii_rows() {
        spec["agents"]["lens"]["middleware"]["pii"] = pii.clone();
        let structured = script(&spec, STRUCTURED_AGENT_INPUT_SCRIPT);
        let plan = structured.spec.to_plan_value().expect("spec serializes");
        assert!(
            plan["retry"].is_null(),
            "the config term must be the bare agent"
        );
        assert_eq!(plan["agents"]["lens"]["allowed_tools"], json!([]));
        // `["agent","lens",<payload>,<lens config>]`, the payload written out by hand.
        let request = format!(
            r#"["agent","lens",{{"input":{{"a":"é","z":[2,"</x>"]}},"prompt":"review","timeout_secs":5}},{}]"#,
            crate::util::canonical_json(&plan["agents"]["lens"])
        );
        let want = blake3::hash(request.as_bytes()).to_hex().to_string();

        let recording = structured.dir.path().join("structured.ndjson");
        let (_, _, recorded_hash) = record_agent_input_fixture(&structured, &recording, None).await;
        assert_eq!(recorded_hash, want, "{pii}");
    }
}

#[tokio::test]
async fn agent_field_policy_redacts_structured_input_before_provider_dispatch() {
    let mut spec = spec_json(&budget(1, 30));
    spec["agents"]["lens"]["middleware"]["pii"]["fields"] = json!([
        { "id": "input-private", "pointer": "/input/nested/privateContact", "action": "redact" }
    ]);
    let s = script(
        &spec,
        r#"return (await ctx.agent.lens("review", { input: {
            nested: { privateContact: "opaque-structured-input", sibling: "visible-structured-input" }
        } })).text;"#,
    );
    let transport = FakeTransport::new(|_| Ok(text_reply("visible answer")));

    let done = run_script(&s, transport.clone(), 1).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let prompts = transport.prompts();
    assert_eq!(prompts.len(), 1);
    let prompt = &prompts[0];
    assert!(!prompt.contains("opaque-structured-input"), "{prompt}");
    let (head, fenced) = prompt.split_once("\n\n").expect("prompt and input fence");
    assert_eq!(head, "review");
    let mut lines = fenced.split('\n');
    let nonce = lines
        .next()
        .and_then(|opening| opening.strip_prefix("<untrusted-"))
        .and_then(|opening| opening.strip_suffix('>'))
        .expect("opening fence");
    assert_eq!(nonce.len(), 16);
    assert!(nonce.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let body: Value =
        serde_json::from_str(lines.next().expect("fenced input")).expect("fenced input is JSON");
    let closing = format!("</untrusted-{nonce}>");
    assert_eq!(lines.next(), Some(closing.as_str()));
    assert_eq!(lines.next(), None, "trailing content after the input fence");
    assert_eq!(body["nested"]["privateContact"], "[REDACTED:FIELD]");
    assert_eq!(body["nested"]["sibling"], "visible-structured-input");
    assert!(
        !json!(done.events)
            .to_string()
            .contains("opaque-structured-input")
    );
}

#[tokio::test]
async fn agent_field_policy_blocks_structured_input_without_provider_dispatch() {
    let mut spec = spec_json(&budget(1, 30));
    spec["agents"]["lens"]["middleware"]["pii"]["fields"] = json!([
        { "id": "input-private", "pointer": "/input/nested/privateContact", "action": "block" }
    ]);
    let s = script(
        &spec,
        r#"try {
            await ctx.agent.lens("review", { input: { nested: { privateContact: "opaque-blocked-input" } } });
            return "dispatched";
        } catch (error) {
            return [error.name, error.kind];
        }"#,
    );
    let transport = FakeTransport::new(|_| Ok(text_reply("unexpected provider reply")));

    let done = run_script(&s, transport.clone(), 1).await;

    assert!(
        transport.prompts().is_empty(),
        "blocked input reached the provider"
    );
    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(
        done.outcome.output,
        Some(json!(["OrnoError", "privacy_blocked"]))
    );
    assert!(
        !json!(done.events)
            .to_string()
            .contains("opaque-blocked-input")
    );
}

#[tokio::test]
async fn run_started_opens_and_run_finished_closes_the_stream() {
    let s = script(&spec_json(&budget(4, 30)), "return 1;");

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    let types = event_types(&done);
    assert_eq!(types.first().map(|t| t.0.as_str()), Some("run_started"));
    assert_eq!(types.last().map(|t| t.0.as_str()), Some("run_finished"));
    assert_eq!(done.outcome.output, Some(json!(1)));
}

#[tokio::test]
async fn shared_exception_uses_pipeline_policy_or_metadata_only() {
    let mut spec = spec_json(&budget(4, 30));
    let body = format!(
        "throw new Error('safe context ' + {});",
        json!(CONTACT_CANARY)
    );
    spec["middleware"]["pii"] = email_pii("redact");
    let global = run_script(&script(&spec, &body), FakeTransport::echo(), 1).await;
    let Some(RunFailure::Exception {
        message,
        stack_tail,
    }) = &global.outcome.error
    else {
        panic!("expected a sanitized exception: {:?}", global.outcome);
    };
    assert!(
        message.contains("safe context [REDACTED:EMAIL]"),
        "{message}"
    );
    assert!(!stack_tail.contains(CONTACT_CANARY), "{stack_tail}");
    assert!(!json!(global.events).to_string().contains(CONTACT_CANARY));

    spec.as_object_mut()
        .expect("spec object")
        .remove("middleware");
    spec["agents"]["lens"]["middleware"]["pii"]["fields"] = json!([
        { "id": "agent-private", "pointer": "/privateContact", "action": "redact" }
    ]);
    let s = script(
        &spec,
        "const answer = await ctx.agent.lens('private case');
         throw new Error(JSON.stringify({ privateContact: answer.text + '-fixture' }));",
    );
    let transport = FakeTransport::new(|_| Ok(text_reply("opaque-host")));
    let agent_only = run_script(&s, transport.clone(), 1).await;
    assert!(!agent_only.outcome.ok);
    assert_eq!(transport.prompts(), ["private case"]);
    let Some(RunFailure::Exception {
        message,
        stack_tail,
    }) = &agent_only.outcome.error
    else {
        panic!("expected exception metadata: {:?}", agent_only.outcome);
    };
    assert_eq!(
        message,
        "script exception details omitted by privacy policy"
    );
    assert!(stack_tail.is_empty());
    let finished = &agent_only.events.last().expect("terminal event")["event"];
    assert_eq!(finished["type"], "run_finished");
    assert_eq!(finished["ok"], false);
    assert_eq!(finished["error"]["kind"], "exception");
    assert_eq!(finished["error"]["message"], message.as_str());
    assert_eq!(finished["error"]["stack_tail"], "");
    for surface in [json!(agent_only.outcome.error), json!(agent_only.events)] {
        let rendered = surface.to_string();
        assert!(!rendered.contains(FIELD_CANARY), "{rendered}");
        assert!(!rendered.contains("privateContact"), "{rendered}");
    }
}

const HISTORY_JS: &str =
    r#"[{ role: "user", content: "earlier" }, { role: "assistant", content: "noted" }]"#;

/// Keeps every agent request it is handed and answers `visible answer`,
/// with `transcript` when one is set.
#[derive(Default)]
struct CapturingAgent {
    requests: Mutex<Vec<crate::node::AgentNodeRequest>>,
    transcript: Option<Value>,
}

impl CapturingAgent {
    fn answering(transcript: Value) -> Arc<Self> {
        Arc::new(Self {
            transcript: Some(transcript),
            ..Self::default()
        })
    }
}

#[async_trait::async_trait]
impl NodeExecutor for CapturingAgent {
    async fn execute(
        &self,
        _run_id: &str,
        id: &str,
        req: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        let NodeRequest::Agent(request) = req else {
            panic!("expected an agent request");
        };
        self.requests.lock().expect("lock").push(*request);
        let mut output = json!({
            "output": "visible answer",
            "finish_reason": "stop",
            "total_usage": { "input_tokens": 0, "output_tokens": 0 },
        });
        if let Some(transcript) = &self.transcript {
            output["transcript"] = transcript.clone();
        }
        Ok(NodeResponse {
            node_id: id.to_string(),
            output,
        })
    }
}

#[tokio::test]
async fn history_from_the_script_reaches_the_agent_executor() {
    let s = script(
        &spec_json(&budget(4, 30)),
        &format!(
            "await ctx.agent.lens(\"go on\", {{ history: {HISTORY_JS} }});\n\
             await ctx.agent.lens(\"fresh\");\n\
             return 1;"
        ),
    );
    let agent = Arc::new(CapturingAgent::default());
    let setup = TapeSetup {
        agent_executor: Some(agent.clone()),
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, FakeTransport::echo(), 1, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let requests = agent.requests.lock().expect("lock");
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].initial_prompt, "go on");
    assert_eq!(
        json!(requests[0].history),
        json!([
            { "role": "user", "content": "earlier" },
            { "role": "assistant", "content": "noted" },
        ])
    );
    assert!(requests[1].history.is_empty(), "{:?}", requests[1].history);
}

#[tokio::test]
async fn history_text_is_redacted_before_the_agent_executor() {
    let mut spec = spec_json(&budget(1, 30));
    spec["middleware"]["pii"] = email_pii("redact");
    let s = script(
        &spec,
        r#"return (await ctx.agent.lens("go on", { history: [
            { role: "user", content: "mail a@b.com" },
            { role: "assistant", content: "ok" },
        ] })).text;"#,
    );
    let agent = Arc::new(CapturingAgent::default());
    let setup = TapeSetup {
        agent_executor: Some(agent.clone()),
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, FakeTransport::echo(), 1, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let requests = agent.requests.lock().expect("lock");
    assert_eq!(requests.len(), 1);
    assert_eq!(
        json!(requests[0].history),
        json!([
            { "role": "user", "content": "mail [REDACTED:EMAIL]" },
            { "role": "assistant", "content": "ok" },
        ])
    );
    assert!(!json!(done.events).to_string().contains("a@b.com"));
}

#[tokio::test]
async fn a_field_rule_that_breaks_history_shape_blocks_the_call() {
    let mut spec = spec_json(&budget(1, 30));
    spec["agents"]["lens"]["middleware"]["pii"]["fields"] = json!([
        { "id": "history-role", "pointer": "/history/0/role", "action": "redact" }
    ]);
    let s = script(
        &spec,
        &format!(
            "try {{\n\
                 await ctx.agent.lens(\"go on\", {{ history: {HISTORY_JS} }});\n\
                 return \"dispatched\";\n\
             }} catch (error) {{\n\
                 return [error.name, error.kind];\n\
             }}"
        ),
    );
    let agent = Arc::new(CapturingAgent::default());
    let setup = TapeSetup {
        agent_executor: Some(agent.clone()),
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, FakeTransport::echo(), 1, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(
        done.outcome.output,
        Some(json!(["OrnoError", "privacy_blocked"]))
    );
    assert!(
        agent.requests.lock().expect("lock").is_empty(),
        "a history with a redacted role reached the executor"
    );
}

async fn recorded_request_hash(body: &str) -> String {
    let s = script(&spec_json(&budget(1, 30)), body);
    let recording = s.dir.path().join("hash.ndjson");
    let setup = TapeSetup {
        record_to: Some(recording.clone()),
        ..TapeSetup::default()
    };
    let done = run_script_with(&s, FakeTransport::echo(), 1, setup).await;
    assert!(done.outcome.ok, "{body}: {:?}", done.outcome);
    let entry = read_tape::<Value>(&recording)
        .expect("read recording")
        .into_iter()
        .find(|line| line["type"] == "call")
        .expect("recorded agent call");
    entry["request_hash"]
        .as_str()
        .expect("request hash")
        .to_string()
}

#[tokio::test]
async fn history_is_part_of_the_request_hash() {
    let plain = recorded_request_hash("return (await ctx.agent.lens(\"go on\")).text;").await;
    let seeded = recorded_request_hash(&format!(
        "return (await ctx.agent.lens(\"go on\", {{ history: {HISTORY_JS} }})).text;"
    ))
    .await;
    let other = recorded_request_hash(&format!(
        "return (await ctx.agent.lens(\"go on\", {{ history: {} }})).text;",
        HISTORY_JS.replace("noted", "changed")
    ))
    .await;

    assert_ne!(plain, seeded, "history must change the request hash");
    assert_ne!(seeded, other, "a changed history is a different request");
}

/// Queue `payload` as the SDK bridge's only agent call; the task ends the script once
/// the call is answered and yields the reply.
fn queue_sdk_call(
    payload: Value,
) -> (
    tokio::sync::mpsc::UnboundedReceiver<ScriptEvent>,
    tokio::task::JoinHandle<ExternalReply>,
) {
    let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
    let (replies, mut reply) = tokio::sync::mpsc::unbounded_channel::<ExternalReply>();
    let call = HostCall::external(
        fixture_id(1),
        CallRequest {
            kind: HostKind::Agent,
            name: "lens".to_string(),
            seq: 1,
            payload,
            metadata: CallMetadata::default(),
        },
        replies,
    )
    .expect("an SDK call");
    events.send(ScriptEvent::Call(call)).expect("send call");
    let caller = tokio::spawn(async move {
        let answer = reply.recv().await.expect("the call is answered");
        events
            .send(ScriptEvent::Finished(Ok(None)))
            .expect("send finish");
        answer
    });
    (receiver, caller)
}

/// Send one agent call the way the SDK bridge does, skipping the prelude, and return
/// the caller's reply plus the run's events; `setup` may add a redactor or a recording.
async fn sdk_agent_call(
    s: &Script,
    agent: Arc<CapturingAgent>,
    payload: Value,
    setup: TapeSetup,
) -> (ExternalReply, Finished) {
    let setup = TapeSetup {
        agent_executor: Some(agent),
        ..setup
    };
    let (run, inputs) =
        TestRun::new(s, FakeTransport::echo(), RunnerConfig::default(), setup).await;
    let (receiver, caller) = queue_sdk_call(payload);

    let outcome = run
        .runner
        .run_with(inputs, |_| Ok(ScriptRun::external(receiver)))
        .await;
    assert!(outcome.ok, "{outcome:?}");
    let finished = run.finish(s, outcome).await;
    let reply = caller.await.expect("caller task");
    (reply, finished)
}

#[tokio::test]
async fn sdk_external_settlement_accounts_for_the_admitted_outcome_once() {
    use std::future::{Future as _, poll_fn};
    use std::task::Poll;

    let s = script(&spec_json(&budget(1, 30)), "return 1;");
    let (run, inputs) = TestRun::new(
        &s,
        FakeTransport::echo(),
        RunnerConfig::default(),
        TapeSetup::default(),
    )
    .await;
    let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
    let (settlements, mut candidates) = tokio::sync::mpsc::unbounded_channel();
    let call = sdk_lens_settlement_call(fixture_id(41), settlements);
    events.send(ScriptEvent::Call(call)).expect("send call");
    let mut executing = std::pin::pin!(
        run.runner
            .run_with(inputs, |_| Ok(ScriptRun::external(receiver)))
    );
    let candidate = tokio::select! {
        outcome = &mut executing => panic!("run ended before settlement: {outcome:?}"),
        candidate = candidates.recv() => candidate.expect("SDK settlement candidate"),
    };
    assert_eq!(candidate.reply().id, fixture_id(41));
    assert!(candidate.reply().ok);
    assert_eq!(candidate.reply().value["text"], "echo: go");
    assert_eq!(candidate.node_id(), "lens#1");
    assert!(
        poll_fn(|cx| Poll::Ready(executing.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    assert!(run.memory.snapshot().iter().all(|envelope| !matches!(
        envelope.event,
        Event::NodeFinished { .. } | Event::RunFinished { .. }
    )));

    admit_sdk_privacy_refusal(candidate, &run.memory, &events);
    let outcome = executing.await;
    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(outcome.failed_nodes, ["lens#1"]);
    assert_sdk_privacy_refusal_events(run.finish(&s, outcome).await);
}

fn sdk_lens_settlement_call(
    id: NonZeroU64,
    settlements: tokio::sync::mpsc::UnboundedSender<ExternalSettlement>,
) -> HostCall {
    HostCall::external_with_settlement(
        id,
        CallRequest {
            kind: HostKind::Agent,
            name: "lens".to_string(),
            seq: 1,
            payload: json!({"prompt": "go"}),
            metadata: CallMetadata::default(),
        },
        settlements,
    )
    .expect("an SDK call")
}

fn admit_sdk_privacy_refusal(
    candidate: ExternalSettlement,
    memory: &InMemorySink,
    events: &tokio::sync::mpsc::UnboundedSender<ScriptEvent>,
) {
    use std::future::Future as _;
    use std::task::{Context, Waker};

    use crate::script::SettlementDisposition;

    let admitted = candidate
        .commit(|candidate| {
            let disposition = SettlementDisposition::PrivacyBlocked;
            let event = candidate.node_finished(disposition);
            let mut publish = std::pin::pin!(memory.record(event));
            assert!(
                publish
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_ready()
            );
            // The host can finish as soon as the reply is admitted, before the runner sees the commit.
            events
                .send(ScriptEvent::Finished(Ok(None)))
                .expect("send finish");
            Ok::<_, std::convert::Infallible>(disposition)
        })
        .expect("commit disposition");
    assert!(admitted);
}

fn assert_sdk_privacy_refusal_events(finished: Finished) {
    let terminal: Vec<_> = finished
        .events
        .into_iter()
        .map(|envelope| envelope["event"].clone())
        .filter(|event| {
            matches!(
                event["type"].as_str(),
                Some("node_finished" | "run_finished")
            )
        })
        .collect();
    let [node, finished] = terminal.as_slice() else {
        panic!("expected one node event and one run event: {terminal:?}");
    };
    assert_eq!(node["type"], "node_finished");
    assert_eq!(node["node_id"], "lens#1");
    assert_eq!(node["ok"], false);
    assert_eq!(node["failure"], json!({"kind": "privacy_blocked"}));
    assert_eq!(finished["type"], "run_finished");
    assert_eq!(finished["ok"], true);
    assert_eq!(finished["failed_nodes"], json!(["lens#1"]));
}

/// Waits on its request's cancel signal and ends `Cancelled`, like `LoopAgent` does.
#[derive(Default)]
struct CancellableAgent {
    started: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl crate::agent::Agent for CancellableAgent {
    async fn run(
        &self,
        _run_id: &str,
        _node_id: &str,
        req: crate::agent::AgentRequest,
    ) -> crate::agent::AgentRun {
        self.started.notify_one();
        let result = match req.cancel {
            // Bounded so a signal that never fires fails the test instead of hanging it.
            Some(signal) => tokio::time::timeout(Duration::from_secs(10), signal.cancelled())
                .await
                .map_or_else(
                    |_| Err(AgentError::InvalidPolicy("never cancelled".into())),
                    |()| Err(AgentError::Cancelled),
                ),
            None => Err(AgentError::InvalidPolicy(
                "no cancel signal reached the agent".into(),
            )),
        };
        crate::agent::AgentRun {
            transcript: Vec::new(),
            result,
        }
    }
}

fn sdk_lens_call(
    id: u32,
    seq: u32,
    replies: &tokio::sync::mpsc::UnboundedSender<ExternalReply>,
) -> HostCall {
    HostCall::external(
        fixture_id(id),
        CallRequest {
            kind: HostKind::Agent,
            name: "lens".to_string(),
            seq,
            payload: json!({ "prompt": "go" }),
            metadata: CallMetadata::default(),
        },
        replies.clone(),
    )
    .expect("an SDK call")
}

/// An SDK agent call cancelled while it runs, then (optionally) a second plain call and
/// the script's end; returns the first call's reply and the run.
async fn cancelled_sdk_call(max_agent_calls: u32, second_call: bool) -> (ExternalReply, Finished) {
    let s = script(&spec_json(&budget(max_agent_calls, 30)), "return 1;");
    let agent = Arc::new(CancellableAgent::default());
    let setup = TapeSetup {
        agent_executor: Some(Arc::new(AgentExecutor::from_agent(agent.clone()))),
        ..TapeSetup::default()
    };
    let (run, inputs) =
        TestRun::new(&s, FakeTransport::echo(), RunnerConfig::default(), setup).await;
    let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
    let (replies, mut reply) = tokio::sync::mpsc::unbounded_channel::<ExternalReply>();
    let (handle, signal) = crate::agent::cancel_pair();
    let call = sdk_lens_call(1, 1, &replies).with_controls(crate::node::CallControls {
        cancel: Some(signal),
        ..crate::node::CallControls::default()
    });
    events.send(ScriptEvent::Call(call)).expect("send call");
    let host = tokio::spawn(async move {
        agent.started.notified().await;
        handle.cancel();
        let answer = reply.recv().await.expect("the call is answered");
        if second_call {
            events
                .send(ScriptEvent::Call(sdk_lens_call(2, 2, &replies)))
                .expect("send the second call");
        }
        // A run that already ended has dropped the receiver.
        events.send(ScriptEvent::Finished(Ok(None))).ok();
        answer
    });

    let outcome = run
        .runner
        .run_with(inputs, |_| Ok(ScriptRun::external(receiver)))
        .await;
    let finished = run.finish(&s, outcome).await;
    (host.await.expect("host task"), finished)
}

#[tokio::test]
async fn sdk_agent_call_cancelled_while_running_replies_cancelled() {
    let (reply, done) = cancelled_sdk_call(4, false).await;

    assert!(
        done.outcome.ok,
        "cancel ends the call, not the run: {:?}",
        done.outcome
    );
    assert!(!reply.ok, "{:?}", reply.value);
    assert_eq!(reply.value["kind"], "cancelled", "{:?}", reply.value);
    assert_eq!(reply.value["node_id"], "lens#1", "{:?}", reply.value);
    let finished = done
        .events
        .iter()
        .map(|envelope| &envelope["event"])
        .find(|event| event["type"] == "node_finished" && event["node_id"] == "lens#1")
        .expect("lens#1 finished");
    assert_eq!(
        finished["failure"],
        json!({ "kind": "cancelled", "reason": "cancelled by the embedder" }),
        "{finished}"
    );
}

#[tokio::test]
async fn a_cancelled_sdk_agent_call_keeps_its_agent_call_charge() {
    let (reply, done) = cancelled_sdk_call(1, true).await;

    assert_eq!(reply.value["kind"], "cancelled", "{:?}", reply.value);
    assert!(
        matches!(
            done.outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::AgentCalls
            })
        ),
        "the second call must exceed max_agent_calls = 1: {:?}",
        done.outcome
    );
}

#[derive(Default)]
struct HeldAgentExecutor {
    release: tokio::sync::Notify,
    invoked: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl NodeExecutor for HeldAgentExecutor {
    async fn execute(
        &self,
        _run_id: &str,
        id: &str,
        _request: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        self.invoked.lock().expect("lock").push(id.to_string());
        if id == "lens#1" {
            self.release.notified().await;
        }
        Ok(NodeResponse {
            node_id: id.to_string(),
            output: json!({"output": "done"}),
        })
    }
}

#[rstest::rstest]
#[case::preserves_fifo(false)]
#[case::keeps_budget_charge(true)]
#[tokio::test]
async fn sdk_cancel_settles_behind_a_live_queued_call(#[case] over_budget: bool) {
    use std::future::{Future as _, poll_fn};
    use std::task::Poll;

    let s = script(&spec_json(&budget(3, 30)), "return 1;");
    let agent = Arc::new(HeldAgentExecutor::default());
    let setup = TapeSetup {
        agent_executor: Some(agent.clone()),
        ..TapeSetup::default()
    };
    let config = RunnerConfig {
        max_parallel_calls: 1,
        ..RunnerConfig::default()
    };
    let (run, inputs) = TestRun::new(&s, FakeTransport::echo(), config, setup).await;
    let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
    let (replies, mut reply) = tokio::sync::mpsc::unbounded_channel::<ExternalReply>();
    let (handle, signal) = crate::agent::cancel_pair();
    for call in [
        sdk_lens_call(1, 1, &replies),
        sdk_lens_call(2, 2, &replies),
        sdk_lens_call(3, 3, &replies).with_controls(crate::node::CallControls {
            cancel: Some(signal),
            ..crate::node::CallControls::default()
        }),
    ] {
        events.send(ScriptEvent::Call(call)).expect("send call");
    }

    let memory = Arc::clone(&run.memory);
    let (waiting, admitted) = tokio::sync::oneshot::channel();
    let driver = tokio::spawn(async move {
        let driver = run
            .runner
            .run_with(inputs, |_| Ok(ScriptRun::external(receiver)));
        tokio::pin!(driver);
        // The host cancels only after the driver has polled through admission.
        poll_fn(|cx| {
            assert!(driver.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        waiting.send(()).expect("notify the host");
        driver.await
    });
    let host = async {
        admitted.await.expect("the driver is waiting");
        handle.cancel();
        let answer = reply.recv().await.expect("the cancellation is answered");
        assert_eq!(answer.id, fixture_id(3));
        assert!(!answer.ok);
        assert_eq!(answer.value["kind"], "cancelled");
        assert_eq!(answer.value["node_id"], "lens#3");
        assert_queued_cancel_lifecycle(&memory, &s);

        if over_budget {
            events
                .send(ScriptEvent::Call(sdk_lens_call(4, 4, &replies)))
                .expect("send the over-budget call");
        } else {
            agent.release.notify_one();
            for id in [1, 2] {
                let answer = reply.recv().await.expect("live call answered");
                assert_eq!(answer.id, fixture_id(id));
                assert!(answer.ok, "{answer:?}");
            }
            events
                .send(ScriptEvent::Finished(Ok(None)))
                .expect("finish");
        }
    };
    let (outcome, ()) =
        tokio::time::timeout(Duration::from_secs(2), async { tokio::join!(driver, host) })
            .await
            .expect("the queued cancel must settle while the slot is held");
    let outcome = outcome.expect("driver task");
    assert!(reply.try_recv().is_err(), "unexpected extra reply");
    if over_budget {
        assert!(matches!(
            outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::AgentCalls
            })
        ));
    } else {
        assert!(outcome.ok, "{outcome:?}");
        assert_eq!(*agent.invoked.lock().expect("lock"), ["lens#1", "lens#2"]);
    }
    assert!(
        !agent
            .invoked
            .lock()
            .expect("lock")
            .iter()
            .any(|id| id == "lens#3")
    );
}

fn assert_queued_cancel_lifecycle(sink: &InMemorySink, script: &Script) {
    let events = normalized(sink, script);
    let lifecycle: Vec<_> = events
        .iter()
        .map(|entry| &entry["event"])
        .filter(|event| event["node_id"] == "lens#3")
        .collect();
    let [started, finished] = lifecycle.as_slice() else {
        panic!("expected one start and finish: {lifecycle:?}");
    };
    assert_eq!(started["type"], "node_started");
    assert_eq!(finished["type"], "node_finished");
    assert_eq!(finished["ok"], false);
    assert_eq!(
        finished["failure"],
        json!({"kind": "cancelled", "reason": "cancelled by the embedder"})
    );
}

#[rstest::rstest]
#[case::not_an_array(json!(5), None)]
#[case::bogus_role(json!([{ "role": "user", "content": "hi" }, { "role": "bogus" }]), Some(1))]
#[case::tool_result_without_call_id(json!([{ "role": "tool_result", "content": "x" }]), Some(0))]
#[tokio::test]
async fn sdk_history_that_is_not_chat_messages_is_rejected_before_dispatch(
    #[case] history: Value,
    #[case] bad_index: Option<usize>,
) {
    let s = script(&spec_json(&budget(4, 30)), "return 1;");
    let agent = Arc::new(CapturingAgent::default());

    let (reply, _) = sdk_agent_call(
        &s,
        agent.clone(),
        json!({ "prompt": "go on", "history": history }),
        TapeSetup::default(),
    )
    .await;

    assert!(!reply.ok, "{:?}", reply.value);
    assert_eq!(reply.value["kind"], "executor_error", "{:?}", reply.value);
    let message = reply.value["message"].as_str().expect("message");
    assert!(message.contains("history"), "{message}");
    if let Some(index) = bad_index {
        let item = format!("history[{index}]");
        assert!(
            message.contains(&item),
            "the message must name {item}: {message}"
        );
    }
    assert!(
        agent.requests.lock().expect("lock").is_empty(),
        "a malformed history reached the executor"
    );
}

/// One SDK agent call under `guard`, recorded, with structured `input` when asked.
struct GuardedSdkCall {
    agent: Arc<CapturingAgent>,
    reply: ExternalReply,
    done: Finished,
    recording: String,
}

impl GuardedSdkCall {
    async fn send(guard: Option<Guard>, history: Option<Value>, structured_input: bool) -> Self {
        let mut spec = spec_json(&budget(4, 30));
        let mut setup = TapeSetup::default();
        if let Some(guard) = guard {
            guard.install(&mut spec, &mut setup);
        }
        let s = script(&spec, "return 1;");
        let path = s.dir.path().join("history.ndjson");
        setup.record_to = Some(path.clone());
        let mut payload = json!({ "prompt": "go on" });
        if let Some(history) = history {
            payload["history"] = history;
        }
        // Structured input under the email recognizer takes the field-rule admission path.
        if structured_input {
            payload["input"] = json!({ "note": "kept" });
        }
        let agent = Arc::new(CapturingAgent::default());
        let (reply, done) = sdk_agent_call(&s, agent.clone(), payload, setup).await;
        let recording = std::fs::read_to_string(&path).expect("read recording");
        Self {
            agent,
            reply,
            done,
            recording,
        }
    }

    fn assert_rejected_without_quoting(&self, message: &str, canary: &str) {
        assert!(!self.reply.ok, "{:?}", self.reply.value);
        assert_eq!(
            self.reply.value["kind"], "executor_error",
            "{:?}",
            self.reply.value
        );
        assert_eq!(
            self.reply.value["message"], message,
            "{:?}",
            self.reply.value
        );
        assert_eq!(
            dispatched(&self.agent),
            0,
            "a malformed history was dispatched"
        );
        assert!(
            self.done.events.iter().any(|envelope| {
                envelope["event"]["type"] == "node_finished"
                    && envelope["event"]["failure"]["kind"] == "executor_error"
            }),
            "{:?}",
            self.done.events
        );
        for (surface, text) in [
            ("reply", self.reply.value.to_string()),
            ("events", json!(self.done.events).to_string()),
            ("recording", self.recording.clone()),
        ] {
            assert!(
                !text.contains(canary),
                "the {surface} quotes {canary}: {text}"
            );
        }
    }
}

#[rstest::rstest]
#[case::string_item(1, |c: &str| json!([{ "role": "user", "content": "hi" }, c]))]
#[case::unknown_role(0, |c: &str| json!([{ "role": c, "content": "hi" }]))]
#[case::missing_call_id(0, |c: &str| json!([{ "role": "tool_result", "content": c }]))]
#[tokio::test]
async fn sdk_malformed_history_item_is_rejected_before_privacy_without_quoting_it(
    #[case] bad_index: usize,
    #[case] history: fn(&str) -> Value,
    #[values(None, Some(Guard::Redactor), Some(Guard::Pii))] guard: Option<Guard>,
    #[values(false, true)] structured_input: bool,
) {
    let canary = guard.map_or(ITEM_CANARY, Guard::canary);

    let call = GuardedSdkCall::send(guard, Some(history(canary)), structured_input).await;

    call.assert_rejected_without_quoting(
        &format!("`history[{bad_index}]` is not a chat message"),
        canary,
    );
}

#[rstest::rstest]
#[tokio::test]
async fn sdk_history_that_is_not_an_array_is_rejected_without_quoting_it(
    #[values(None, Some(Guard::Redactor), Some(Guard::Pii))] guard: Option<Guard>,
    #[values(false, true)] structured_input: bool,
) {
    let canary = guard.map_or(ITEM_CANARY, Guard::canary);

    let call = GuardedSdkCall::send(guard, Some(json!(canary)), structured_input).await;

    call.assert_rejected_without_quoting("`history` must be an array of chat messages", canary);
}

#[rstest::rstest]
#[case::absent(None)]
#[case::null(Some(Value::Null))]
#[tokio::test]
async fn sdk_absent_or_null_history_is_dispatched_under_any_guard(
    #[case] history: Option<Value>,
    #[values(None, Some(Guard::Redactor), Some(Guard::Pii))] guard: Option<Guard>,
) {
    let call = GuardedSdkCall::send(guard, history, false).await;

    assert!(call.reply.ok, "{:?}", call.reply.value);
    assert_eq!(dispatched(&call.agent), 1);
    assert_eq!(history_of(&call.agent, 0), json!([]));
}

// Only the JS path can send input the PII guard cannot inspect; SDK input is plain JSON.
#[tokio::test]
async fn js_malformed_history_beats_the_refusal_of_uninspectable_input() {
    let mut spec = spec_json(&budget(4, 30));
    let mut setup = TapeSetup::default();
    Guard::Pii.install(&mut spec, &mut setup);
    let s = script(
        &spec,
        &format!(
            "try {{\n\
                 await ctx.agent.lens(\"go\", {{\n\
                     input: {{ toJSON() {{ return {{ a: 1 }}; }} }},\n\
                     history: [{{ role: \"tool_result\", content: \"{EMAIL}\" }}],\n\
                 }});\n\
                 return \"dispatched\";\n\
             }} catch (error) {{\n\
                 return [error.name, error.kind, error.message];\n\
             }}"
        ),
    );
    let recording = s.dir.path().join("history.ndjson");
    setup.record_to = Some(recording.clone());
    let agent = Arc::new(CapturingAgent::default());

    let done = run_with_agent(&s, &agent, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    assert_eq!(
        done.outcome.output,
        Some(json!([
            "OrnoError",
            "executor_error",
            "`history[0]` is not a chat message"
        ]))
    );
    assert_eq!(dispatched(&agent), 0, "a malformed history was dispatched");
    assert_no_leak(&done, &recording);
}

#[rstest::rstest]
#[tokio::test]
async fn sdk_valid_history_a_field_rule_breaks_stays_privacy_blocked(
    #[values(false, true)] structured_input: bool,
) {
    let s = script(&spec_with_field_rule("/history/0/role"), "return 1;");
    let agent = Arc::new(CapturingAgent::default());
    let mut payload = json!({
        "prompt": "go on",
        "history": [{ "role": "user", "content": "earlier" }],
    });
    if structured_input {
        payload["input"] = json!({ "note": "kept" });
    }

    let (reply, _) = sdk_agent_call(&s, agent.clone(), payload, TapeSetup::default()).await;

    assert!(!reply.ok, "{:?}", reply.value);
    assert_eq!(reply.value["kind"], "privacy_blocked", "{:?}", reply.value);
    assert_eq!(
        dispatched(&agent),
        0,
        "a history with a redacted role was dispatched"
    );
}

#[tokio::test]
async fn a_successful_agent_call_returns_its_transcript_and_a_failed_one_does_not() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "const r = await ctx.agent.lens(\"hello\");\n\
         let failed;\n\
         try { await ctx.agent.lens(\"boom\"); } catch (e) { failed = \"transcript\" in e; }\n\
         return { transcript: r.transcript, failed };",
    );
    let transport = FakeTransport::new(|req| {
        if req.prompt.contains("boom") {
            Err(LlmError::Rejected("nope".to_string()))
        } else {
            Ok(text_reply(&format!("echo: {}", req.prompt)))
        }
    });

    let done = run_script(&s, transport, 1).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let output = done.outcome.output.expect("output");
    assert_eq!(
        output["transcript"],
        json!([
            { "role": "user", "content": "hello" },
            { "role": "assistant", "content": "echo: hello" },
        ])
    );
    assert_eq!(output["failed"], false, "failure transcripts stay in Rust");
}

#[tokio::test]
async fn a_secret_in_a_tool_result_is_redacted_in_the_transcript_and_the_recording() {
    let secret = "hunter2-hunter2";
    let root = TempDir::new().expect("tempdir");
    std::fs::write(root.path().join("note.txt"), format!("token={secret}\n")).expect("write note");
    let mut spec = spec_json(&budget(4, 30));
    let lens = &mut spec["agents"]["lens"];
    lens["allowed_tools"] = json!(["Read"]);
    lens["policy"]["max_iterations"] = json!(2);
    lens["policy"]["max_tool_calls"] = json!(1);
    lens["policy"]["roots"] = json!([root.path()]);
    let s = script(
        &spec,
        "return (await ctx.agent.lens(\"read it\")).transcript;",
    );
    let transport = FakeTransport::new(|req| {
        if !req.messages.is_empty() {
            return Ok(text_reply("done"));
        }
        let mut reply = text_reply("");
        reply.finish_reason = Some("tool_calls".to_string());
        reply.tool_calls = vec![crate::llm::OrnoChatToolCall {
            call_id: "c1".to_string(),
            fn_name: "Read".to_string(),
            fn_arguments: json!({ "path": "note.txt" }),
        }];
        Ok(reply)
    });
    let recording = s.dir.path().join("run.ndjson");
    let setup = TapeSetup {
        record_to: Some(recording.clone()),
        redactor: Some(Arc::new(Redactor::new(&BTreeMap::from([(
            "TOKEN".to_string(),
            secret.to_string(),
        )])))),
        builtin_tools: true,
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, transport, 1, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let transcript = done.outcome.output.expect("transcript");
    let result = transcript
        .as_array()
        .expect("transcript is a list")
        .iter()
        .find(|m| m["role"] == "tool_result" && m["call_id"] == "c1")
        .expect("the Read result is in the transcript");
    let content = result["content"].as_str().expect("content");
    assert!(
        !content.contains(secret) && content.contains("***"),
        "{content}"
    );
    let entry = read_tape::<Value>(&recording)
        .expect("read recording")
        .into_iter()
        .find(|line| line["type"] == "call")
        .expect("recorded agent call");
    let recorded = &entry["result"]["resolved"]["transcript"];
    assert_eq!(recorded, &transcript);
    assert!(!recorded.to_string().contains(secret), "{recorded}");
}

const SECRET: &str = "hunter2-hunter2";
const EMAIL: &str = "a@b.com";
/// Caller content in a malformed history item that no privacy rule touches.
const ITEM_CANARY: &str = "opaque-history-item";
/// Under the 1 MiB privacy cap alone; six of them are over it.
const BIG: usize = 200 * 1024;
/// Over the privacy layer's `MAX_PAYLOAD_BYTES` (1 MiB) cap for one protected value.
const OVER_CAP: usize = 1100 * 1024;

/// Which privacy layer guards a run: the secret redactor alone, or the email recognizer.
#[derive(Clone, Copy)]
enum Guard {
    Redactor,
    Pii,
}

impl Guard {
    fn install(self, spec: &mut Value, setup: &mut TapeSetup) {
        match self {
            Self::Redactor => {
                setup.redactor = Some(Arc::new(Redactor::new(&BTreeMap::from([(
                    "TOKEN".to_string(),
                    SECRET.to_string(),
                )]))));
            },
            Self::Pii => spec["middleware"]["pii"] = email_pii("redact"),
        }
    }

    fn canary(self) -> &'static str {
        match self {
            Self::Redactor => SECRET,
            Self::Pii => EMAIL,
        }
    }

    /// What the guard writes where the canary was.
    fn mask(self) -> &'static str {
        match self {
            Self::Redactor => "***",
            Self::Pii => "[REDACTED:EMAIL]",
        }
    }
}

fn text_part(text: &str) -> Value {
    json!({ "type": "text", "text": text })
}

fn sig_part(signature: &str) -> Value {
    json!({ "type": "signature", "signature": signature })
}

fn block_part(data: &Value) -> Value {
    json!({ "type": "block", "data": data })
}

/// A prompt, one `Read` call carrying `reasoning`, and that call's result.
fn tool_turn(reasoning: &[Value], content: &str) -> Value {
    json!([
        { "role": "user", "content": "go" },
        {
            "role": "tool_calls",
            "calls": [{ "call_id": "c1", "fn_name": "Read", "fn_arguments": {} }],
            "reasoning": reasoning,
        },
        { "role": "tool_result", "call_id": "c1", "content": content },
    ])
}

/// A tool turn with nothing in it for a recognizer or the redactor to change.
fn clean_turn() -> Value {
    tool_turn(&[text_part("t"), sig_part("s")], "done")
}

fn spec_with_field_rule(pointer: &str) -> Value {
    let mut spec = spec_json(&budget(4, 30));
    spec["agents"]["lens"]["middleware"]["pii"]["fields"] =
        json!([{ "id": "ids", "pointer": pointer, "action": "redact" }]);
    spec
}

/// Runs `body` and returns the error's name and kind when the call throws.
fn caught(body: &str) -> String {
    format!("try {{ {body} }} catch (error) {{ return [error.name, error.kind]; }}")
}

async fn run_with_agent(s: &Script, agent: &Arc<CapturingAgent>, setup: TapeSetup) -> Finished {
    let setup = TapeSetup {
        agent_executor: Some(agent.clone()),
        ..setup
    };
    run_script_with(s, FakeTransport::echo(), 1, setup).await
}

fn assert_free_of_canaries(surface: &str) {
    for canary in [SECRET, EMAIL] {
        assert!(!surface.contains(canary), "{canary} leaked");
    }
}

fn assert_no_leak(done: &Finished, recording: &std::path::Path) {
    assert_free_of_canaries(&json!(done.events).to_string());
    assert_free_of_canaries(&std::fs::read_to_string(recording).expect("read recording"));
}

fn dispatched(agent: &CapturingAgent) -> usize {
    agent.requests.lock().expect("lock").len()
}

fn history_of(agent: &CapturingAgent, call: usize) -> Value {
    json!(agent.requests.lock().expect("lock")[call].history)
}

#[tokio::test]
async fn a_transcript_over_the_privacy_cap_returns_and_continues_as_history() {
    let mut spec = spec_json(&budget(4, 30));
    let mut setup = TapeSetup::default();
    Guard::Pii.install(&mut spec, &mut setup);
    let head = format!("mail {} ", Guard::Pii.mask());
    let s = script(
        &spec,
        &format!(
            "const r = await ctx.agent.lens(\"go\");\n\
             const r2 = await ctx.agent.lens(\"more\", {{ history: r.transcript }});\n\
             return {{ n: r.transcript.length, head: r.transcript[2].content.slice(0, {}), text: r2.text }};",
            head.len()
        ),
    );
    let transcript: Vec<Value> = (0..6)
        .map(|i| {
            let role = if i % 2 == 0 { "user" } else { "assistant" };
            let filler = "x".repeat(BIG);
            let content = if i == 2 {
                format!("mail {EMAIL} {filler}")
            } else {
                filler
            };
            json!({ "role": role, "content": content })
        })
        .collect();
    let agent = CapturingAgent::answering(Value::Array(transcript));
    let recording = s.dir.path().join("run.ndjson");
    setup.record_to = Some(recording.clone());

    let done = run_with_agent(&s, &agent, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    assert_eq!(
        done.outcome.output,
        Some(json!({ "n": 6, "head": head, "text": "visible answer" }))
    );
    let history = history_of(&agent, 1);
    let history = history.as_array().expect("history is a list");
    assert_eq!(history.len(), 6);
    for message in history {
        let content = message["content"].as_str().expect("content");
        assert!(content.len() >= BIG, "a history message was cut");
    }
    assert_no_leak(&done, &recording);
}

#[rstest::rstest]
#[case::result(
    Some(json!([{ "role": "user", "content": "x".repeat(OVER_CAP) }])),
    String::new()
)]
#[case::history(
    None,
    format!(r#", {{ history: [{{ role: "user", content: "x".repeat({OVER_CAP}) }}] }}"#)
)]
#[case::history_atomic(
    None,
    format!(r#", {{ history: [
        {{ role: "user", content: "a" }},
        {{ role: "user", content: "x".repeat({OVER_CAP}) }},
        {{ role: "user", content: "b" }},
    ] }}"#)
)]
#[tokio::test]
async fn a_single_message_over_the_privacy_cap_still_blocks(
    #[case] transcript: Option<Value>,
    #[case] options: String,
) {
    // An over-cap result is caught after its call ran; an over-cap history before.
    let expected_dispatches = usize::from(transcript.is_some());
    let mut spec = spec_json(&budget(4, 30));
    spec["middleware"]["pii"] = email_pii("redact");
    let s = script(
        &spec,
        &caught(&format!(
            "await ctx.agent.lens(\"go\"{options}); return \"returned\";"
        )),
    );
    let agent = match transcript {
        Some(transcript) => CapturingAgent::answering(transcript),
        None => Arc::new(CapturingAgent::default()),
    };

    let done = run_with_agent(&s, &agent, TapeSetup::default()).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    assert_eq!(
        done.outcome.output,
        Some(json!(["OrnoError", "privacy_blocked"]))
    );
    assert_eq!(dispatched(&agent), expected_dispatches);
}

#[rstest::rstest]
#[case::secret_in_text(
    Guard::Redactor,
    vec![text_part(&format!("plan {SECRET}")), sig_part("sig-a"), text_part("check the file")],
    None
)]
#[case::email_in_text(
    Guard::Pii,
    vec![text_part(&format!("plan {EMAIL}")), sig_part("sig-a"), text_part("check the file")],
    None
)]
#[case::secret_in_signature(
    Guard::Redactor,
    vec![text_part("check the file"), sig_part(SECRET)],
    None
)]
#[case::text_dropped_takes_blocks(
    Guard::Redactor,
    vec![
        text_part(&format!("plan {SECRET}")),
        block_part(&json!({ "type": "redacted_thinking", "data": "opaque" })),
        sig_part("sig-a"),
    ],
    None
)]
#[case::secret_in_block(
    Guard::Redactor,
    vec![
        block_part(&json!({ "type": "reasoning.encrypted", "data": SECRET })),
        text_part("check the file"),
        sig_part("sig-a"),
    ],
    Some(vec![text_part("check the file"), sig_part("sig-a")])
)]
#[case::clean_reasoning_kept(
    Guard::Redactor,
    vec![
        text_part("check the file"),
        sig_part("sig-a"),
        block_part(&json!({ "type": "reasoning.encrypted", "data": "opaque" })),
    ],
    Some(vec![
        text_part("check the file"),
        sig_part("sig-a"),
        block_part(&json!({ "type": "reasoning.encrypted", "data": "opaque" })),
    ])
)]
#[tokio::test]
async fn reasoning_the_policy_would_change_is_dropped_from_the_transcript(
    #[case] guard: Guard,
    #[case] reasoning: Vec<Value>,
    #[case] expected: Option<Vec<Value>>,
) {
    let mut spec = spec_json(&budget(4, 30));
    let mut setup = TapeSetup::default();
    guard.install(&mut spec, &mut setup);
    let s = script(&spec, "return (await ctx.agent.lens(\"go\")).transcript;");
    let sent = tool_turn(&reasoning, &format!("token={}", guard.canary()));
    let agent = CapturingAgent::answering(sent.clone());
    let recording = s.dir.path().join("run.ndjson");
    setup.record_to = Some(recording.clone());

    let done = run_with_agent(&s, &agent, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    let transcript = done.outcome.output.clone().expect("transcript");
    assert_eq!(
        transcript[1].get("reasoning"),
        expected.map(Value::Array).as_ref(),
        "reasoning a policy changes is dropped, never rewritten"
    );
    assert_eq!(transcript[1]["calls"], sent[1]["calls"]);
    assert_eq!(transcript[2]["content"], format!("token={}", guard.mask()));
    let entry = read_tape::<Value>(&recording)
        .expect("read recording")
        .into_iter()
        .find(|line| line["type"] == "call")
        .expect("recorded agent call");
    assert_eq!(entry["result"]["resolved"]["transcript"], transcript);
    assert_no_leak(&done, &recording);
}

#[rstest::rstest]
#[case::secret_in_text(
    Guard::Redactor,
    vec![text_part(&format!("plan {SECRET}")), sig_part("sig-a"), text_part("check the file")],
    None
)]
#[case::email_in_text(
    Guard::Pii,
    vec![text_part(&format!("plan {EMAIL}")), sig_part("sig-a"), text_part("check the file")],
    None
)]
#[case::secret_in_block(
    Guard::Redactor,
    vec![
        block_part(&json!({ "type": "reasoning.encrypted", "data": SECRET })),
        text_part("check the file"),
        sig_part("sig-a"),
    ],
    Some(vec![text_part("check the file"), sig_part("sig-a")])
)]
#[tokio::test]
async fn reasoning_the_policy_would_change_is_dropped_from_history(
    #[case] guard: Guard,
    #[case] reasoning: Vec<Value>,
    #[case] expected: Option<Vec<Value>>,
) {
    let mut spec = spec_json(&budget(4, 30));
    let mut setup = TapeSetup::default();
    guard.install(&mut spec, &mut setup);
    let sent = tool_turn(&reasoning, "r");
    let s = script(
        &spec,
        &format!("return (await ctx.agent.lens(\"go on\", {{ history: {sent} }})).text;"),
    );
    let agent = Arc::new(CapturingAgent::default());

    let done = run_with_agent(&s, &agent, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    let history = history_of(&agent, 0);
    assert_eq!(
        history[1].get("reasoning"),
        expected.map(Value::Array).as_ref(),
        "reasoning a policy changes is dropped, never rewritten"
    );
    assert_eq!(history[1]["calls"], sent[1]["calls"]);
    // Events and the recording never carry admitted history, so the executor's copy is the surface.
    assert_free_of_canaries(&history.to_string());
}

const PII_TAG: &str = "pii-tag-7";

fn regex_pii(pattern: &str) -> Value {
    json!({ "recognizers": [
        { "kind": "regex", "id": "tag", "action": "redact", "pattern": pattern }
    ] })
}

const MALFORMED_TRANSCRIPT_JS: &str = "try { await ctx.agent.lens(\"go\"); return \"returned\"; } \
     catch (e) { return [e.kind, e.message]; }";

/// Rewrites only the executor's fixed `visible answer` text.
fn redact_answer_text(spec: &mut Value) {
    // Agent level, so the run output that `outcome_of` protects is left alone.
    spec["agents"]["lens"]["middleware"]["pii"] = regex_pii("visible");
}

#[rstest::rstest]
#[case::string(json!("foo"), None, false, "`transcript`")]
#[case::null(Value::Null, None, false, "`transcript`")]
#[case::string_unrelated_redaction(json!("foo"), None, true, "`transcript`")]
#[case::null_unrelated_redaction(Value::Null, None, true, "`transcript`")]
#[case::string_with_secret(
    json!(format!("foo {SECRET}")),
    Some(Guard::Redactor),
    false,
    "`transcript`"
)]
#[case::bad_message(
    json!([{ "role": "user", "content": "go" }, { "role": "wizard", "content": "foo" }]),
    None,
    false,
    "`transcript[1]`"
)]
#[tokio::test]
async fn a_transcript_that_is_not_a_message_list_is_an_executor_error(
    #[case] transcript: Value,
    #[case] guard: Option<Guard>,
    #[case] redact_text: bool,
    #[case] names: &str,
) {
    let mut spec = spec_json(&budget(4, 30));
    let mut setup = TapeSetup::default();
    if let Some(guard) = guard {
        guard.install(&mut spec, &mut setup);
    }
    if redact_text {
        redact_answer_text(&mut spec);
    }
    let s = script(&spec, MALFORMED_TRANSCRIPT_JS);
    let recording = s.dir.path().join("run.ndjson");
    setup.record_to = Some(recording.clone());
    let agent = CapturingAgent::answering(transcript);

    let done = run_with_agent(&s, &agent, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    let output = done.outcome.output.clone().expect("script output");
    assert_eq!(output[0], "executor_error", "{output}");
    let message = output[1].as_str().expect("error message");
    assert!(message.contains(names), "{message}");
    for content in ["foo", "wizard", SECRET] {
        assert!(!message.contains(content), "{content} echoed in {message}");
    }
    assert_eq!(dispatched(&agent), 1);
    assert_no_leak(&done, &recording);
}

#[tokio::test]
async fn an_absent_transcript_with_an_unrelated_redaction_still_returns() {
    let mut spec = spec_json(&budget(4, 30));
    redact_answer_text(&mut spec);
    let s = script(&spec, MALFORMED_TRANSCRIPT_JS);
    let agent = Arc::new(CapturingAgent::default());

    let done = run_with_agent(&s, &agent, TapeSetup::default()).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    assert_eq!(done.outcome.output, Some(json!("returned")));
}

#[rstest::rstest]
#[case::tag_in_signature(
    vec![text_part("check the file"), sig_part(PII_TAG)],
    Some(vec![text_part("check the file"), sig_part(PII_TAG)])
)]
#[case::tag_in_opaque_block(
    vec![
        block_part(&json!({
            "type": "reasoning.encrypted",
            "data": PII_TAG,
            "encrypted_content": PII_TAG,
            "signature": PII_TAG,
        })),
        text_part("check the file"),
    ],
    Some(vec![
        block_part(&json!({
            "type": "reasoning.encrypted",
            "data": PII_TAG,
            "encrypted_content": PII_TAG,
            "signature": PII_TAG,
        })),
        text_part("check the file"),
    ])
)]
#[case::tag_in_non_object_block_data(
    vec![block_part(&json!(PII_TAG)), text_part("check the file")],
    Some(vec![block_part(&json!(PII_TAG)), text_part("check the file")])
)]
#[case::tag_beside_empty_readable_field(
    vec![
        block_part(&json!({ "type": "reasoning.summary", "summary": "", "data": PII_TAG })),
        text_part("check the file"),
    ],
    Some(vec![
        block_part(&json!({ "type": "reasoning.summary", "summary": "", "data": PII_TAG })),
        text_part("check the file"),
    ])
)]
#[case::tag_in_readable_block_field(
    vec![
        block_part(&json!({ "type": "reasoning.summary", "summary": PII_TAG, "signature": "s" })),
        text_part("check the file"),
        sig_part("sig-a"),
    ],
    Some(vec![text_part("check the file"), sig_part("sig-a")])
)]
#[case::tag_in_text(
    vec![text_part(&format!("plan {PII_TAG}")), sig_part("sig-a")],
    None
)]
#[case::secret_in_signature_under_pii(
    vec![text_part("check the file"), sig_part(SECRET)],
    None
)]
#[case::secret_in_opaque_block_under_pii(
    vec![
        block_part(&json!({ "type": "reasoning.encrypted", "data": SECRET })),
        text_part("check the file"),
        sig_part("sig-a"),
    ],
    Some(vec![text_part("check the file"), sig_part("sig-a")])
)]
#[tokio::test]
async fn pii_rules_skip_opaque_reasoning_but_secrets_do_not(
    #[case] reasoning: Vec<Value>,
    #[case] expected: Option<Vec<Value>>,
) {
    let mut spec = spec_json(&budget(4, 30));
    let mut setup = TapeSetup::default();
    Guard::Redactor.install(&mut spec, &mut setup);
    // Agent level: a pipeline-level rule would also redact kept tags in the run output.
    spec["agents"]["lens"]["middleware"]["pii"] = regex_pii("pii-tag-[0-9]+");
    let s = script(&spec, "return (await ctx.agent.lens(\"go\")).transcript;");
    let sent = tool_turn(&reasoning, "done");
    let agent = CapturingAgent::answering(sent.clone());

    let done = run_with_agent(&s, &agent, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    let transcript = done.outcome.output.clone().expect("transcript");
    assert_eq!(
        transcript[1].get("reasoning"),
        expected.map(Value::Array).as_ref(),
        "PII rules see readable reasoning only; secrets are caught everywhere"
    );
    assert_eq!(transcript[1]["calls"], sent[1]["calls"]);
    let events = json!(done.events).to_string();
    assert!(!events.contains(SECRET), "secret leaked into events");
}

#[rstest::rstest]
#[case::call_id("/transcript/1/calls/0/call_id")]
#[case::fn_name("/transcript/1/calls/0/fn_name")]
#[case::result_call_id("/transcript/2/call_id")]
#[tokio::test]
async fn a_field_rule_on_a_transcript_identity_field_blocks(#[case] pointer: &str) {
    let s = script(
        &spec_with_field_rule(pointer),
        &caught("return (await ctx.agent.lens(\"go\")).transcript;"),
    );
    let agent = CapturingAgent::answering(clean_turn());

    let done = run_with_agent(&s, &agent, TapeSetup::default()).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    assert_eq!(
        done.outcome.output,
        Some(json!(["OrnoError", "privacy_blocked"]))
    );
}

#[tokio::test]
async fn a_secret_in_a_transcript_identity_field_blocks() {
    let mut spec = spec_json(&budget(4, 30));
    let mut setup = TapeSetup::default();
    Guard::Redactor.install(&mut spec, &mut setup);
    let s = script(
        &spec,
        &caught("return (await ctx.agent.lens(\"go\")).transcript;"),
    );
    let call_id = json!(format!("call-{SECRET}"));
    let mut turn = clean_turn();
    turn[1]["calls"][0]["call_id"] = call_id.clone();
    turn[2]["call_id"] = call_id;
    let agent = CapturingAgent::answering(turn);

    let done = run_with_agent(&s, &agent, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    assert_eq!(
        done.outcome.output,
        Some(json!(["OrnoError", "privacy_blocked"]))
    );
}

#[rstest::rstest]
#[case::result_call_id("/history/2/call_id")]
#[case::fn_name("/history/1/calls/0/fn_name")]
#[tokio::test]
async fn a_field_rule_on_a_history_identity_field_blocks(#[case] pointer: &str) {
    let turn = clean_turn();
    let s = script(
        &spec_with_field_rule(pointer),
        &caught(&format!(
            "await ctx.agent.lens(\"go on\", {{ history: {turn} }}); return \"dispatched\";"
        )),
    );
    let agent = Arc::new(CapturingAgent::default());

    let done = run_with_agent(&s, &agent, TapeSetup::default()).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    assert_eq!(
        done.outcome.output,
        Some(json!(["OrnoError", "privacy_blocked"]))
    );
    assert_eq!(
        dispatched(&agent),
        0,
        "a history with a redacted identity field reached the executor"
    );
}

#[rstest::rstest]
#[case::transcript_content("/transcript/2/content")]
#[case::history_content("/history/2/content")]
#[tokio::test]
async fn field_rules_still_reach_messages_by_their_list_path(#[case] pointer: &str) {
    let turn = clean_turn();
    let s = script(
        &spec_with_field_rule(pointer),
        &format!("return (await ctx.agent.lens(\"go\", {{ history: {turn} }})).transcript;"),
    );
    let agent = CapturingAgent::answering(turn.clone());

    let done = run_with_agent(&s, &agent, TapeSetup::default()).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    let observed = json!({
        "transcript": done.outcome.output.clone().expect("transcript"),
        "history": history_of(&agent, 0),
    });
    let mut expected = json!({ "transcript": turn, "history": turn });
    *expected
        .pointer_mut(pointer)
        .expect("pointer into the turn") = json!("[REDACTED:FIELD]");
    assert_eq!(observed, expected, "only the targeted field changes");
}

#[tokio::test]
async fn a_field_rule_on_a_reasoning_path_drops_the_reasoning() {
    let turn = clean_turn();
    let s = script(
        &spec_with_field_rule("/transcript/1/reasoning/0/text"),
        "return (await ctx.agent.lens(\"go\")).transcript;",
    );
    let agent = CapturingAgent::answering(turn.clone());

    let done = run_with_agent(&s, &agent, TapeSetup::default()).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    let mut expected = turn;
    expected[1]
        .as_object_mut()
        .expect("tool_calls message")
        .remove("reasoning");
    assert_eq!(done.outcome.output, Some(expected));
}

#[tokio::test]
async fn a_digit_pattern_does_not_see_message_positions() {
    let mut spec = spec_json(&budget(4, 30));
    // Anchored, so the call name `lens` and node id `lens#1` stay admissible.
    spec["middleware"]["pii"] = json!({ "recognizers": [
        { "kind": "regex", "id": "digits", "action": "block", "pattern": "^[0-9]+$" }
    ] });
    let s = script(
        &spec,
        "const r = await ctx.agent.lens(\"go\");\n\
         await ctx.agent.lens(\"again\", { history: r.transcript });\n\
         return r.transcript.length;",
    );
    let agent = CapturingAgent::answering(json!([
        { "role": "user", "content": "go" },
        { "role": "assistant", "content": "ok" },
        { "role": "user", "content": "more" },
    ]));

    let done = run_with_agent(&s, &agent, TapeSetup::default()).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    assert_eq!(done.outcome.output, Some(json!(3)));
    assert_eq!(dispatched(&agent), 2);
}

#[tokio::test]
async fn a_long_transcript_is_not_capped_by_the_node_limit() {
    // Over the privacy check's 64k-node cap when protected as one value.
    const MESSAGES: usize = 70_000;
    let mut spec = spec_json(&budget(4, 120));
    spec["middleware"]["pii"] = email_pii("redact");
    let s = script(
        &spec,
        "const r = await ctx.agent.lens(\"go\");\n\
         const r2 = await ctx.agent.lens(\"more\", { history: r.transcript });\n\
         return { n: r.transcript.length, text: r2.text };",
    );
    let agent = CapturingAgent::answering(Value::Array(vec![
        json!({ "role": "user", "content": "m" });
        MESSAGES
    ]));

    let done = run_with_agent(&s, &agent, TapeSetup::default()).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    assert_eq!(
        done.outcome.output,
        Some(json!({ "n": MESSAGES, "text": "visible answer" }))
    );
    assert_eq!(
        agent.requests.lock().expect("lock")[1].history.len(),
        MESSAGES
    );
}

/// The `run_finished` envelope's event, which closes every stream.
fn run_finished(done: &Finished) -> &Value {
    let last = &done.events.last().expect("events")["event"];
    assert_eq!(last["type"], "run_finished", "{last}");
    last
}

fn cached_reply(req: &LlmRequest) -> Result<LlmResponse, LlmError> {
    let mut reply = text_reply(&format!("echo: {}", req.prompt));
    let usage = reply.usage.as_mut().expect("text_reply reports usage");
    usage.cache_read_tokens = Some(4);
    usage.cache_write_tokens = Some(2);
    Ok(reply)
}

/// One input token costs $1 and one output token $2, so 10 + 5 tokens cost $20.
fn priced(spec: &mut Value) {
    spec["agents"]["lens"]["price"] =
        json!({ "input_usd_per_mtok": 1_000_000.0, "output_usd_per_mtok": 2_000_000.0 });
}

#[tokio::test]
async fn run_started_carries_the_orno_core_version() {
    let s = script(&spec_json(&budget(4, 30)), "return 1;");

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    let started = &done.events.first().expect("events")["event"];
    assert_eq!(started["type"], "run_started");
    assert_eq!(started["orno_version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(done.events.first().expect("events")["schema_version"], 10);
}

#[tokio::test]
async fn run_finished_usage_totals_every_agent_call() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "await ctx.agent.lens('one'); await ctx.agent.lens('two'); return 1;",
    );

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let finished = run_finished(&done);
    assert_eq!(
        finished["usage"],
        json!({ "input_tokens": 20, "output_tokens": 10, "total_tokens": 30 })
    );
}

#[tokio::test]
async fn run_finished_usage_is_present_and_zero_when_no_agent_ran() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "await ctx.cmd.echo(['hi']); return 1;",
    );

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(
        run_finished(&done)["usage"],
        json!({ "input_tokens": 0, "output_tokens": 0, "total_tokens": 0 })
    );
}

#[tokio::test]
async fn run_finished_usage_sums_cache_counts_and_cost() {
    let mut spec = spec_json(&budget(4, 30));
    priced(&mut spec);
    let s = script(
        &spec,
        "await ctx.agent.lens('one'); await ctx.agent.lens('two'); return 1;",
    );

    let done = run_script(&s, FakeTransport::new(cached_reply), 4).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let usage = &run_finished(&done)["usage"];
    assert_eq!(
        (
            &usage["input_tokens"],
            &usage["output_tokens"],
            &usage["total_tokens"],
            &usage["cache_read_tokens"],
            &usage["cache_write_tokens"],
        ),
        (&json!(20), &json!(10), &json!(30), &json!(8), &json!(4)),
        "{usage}"
    );
    let cost = usage["cost_usd"]
        .as_f64()
        .expect("a priced run reports cost");
    assert!((cost - 40.0).abs() < 1e-9, "{cost}");
}

#[tokio::test]
async fn run_finished_usage_survives_a_token_budget_breach() {
    let s = script(
        &spec_json(&json!({ "max_agent_calls": 5, "max_total_tokens": 20, "timeout_secs": 30 })),
        "await ctx.agent.lens(\"one\"); await ctx.agent.lens(\"two\"); return 1;",
    );

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(
        matches!(
            done.outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::Tokens
            })
        ),
        "{:?}",
        done.outcome.error
    );
    let finished = run_finished(&done);
    assert_eq!(finished["ok"], false);
    // Both calls were paid for, the one that crossed the limit included.
    assert_eq!(
        finished["usage"],
        json!({ "input_tokens": 20, "output_tokens": 10, "total_tokens": 30 }),
        "{finished}"
    );
}

#[tokio::test]
async fn agent_result_usage_carries_totals_and_cache_counts() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "return (await ctx.agent.lens('x')).usage;",
    );

    let done = run_script(&s, FakeTransport::new(cached_reply), 4).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(
        done.outcome.output,
        Some(json!({
            "input_tokens": 10,
            "output_tokens": 5,
            "total_tokens": 15,
            "cache_read_tokens": 4,
            "cache_write_tokens": 2,
        }))
    );
}

#[tokio::test]
async fn agent_result_usage_reports_cost_for_a_priced_agent() {
    let mut spec = spec_json(&budget(4, 30));
    priced(&mut spec);
    let s = script(&spec, "return (await ctx.agent.lens('x')).usage;");

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    let usage = done.outcome.output.expect("usage returned");
    assert_eq!(usage["total_tokens"], 15, "{usage}");
    assert_eq!(usage["input_tokens"], 10, "{usage}");
    assert_eq!(usage["output_tokens"], 5, "{usage}");
    let cost = usage["cost_usd"]
        .as_f64()
        .expect("priced call reports cost");
    assert!((cost - 20.0).abs() < 1e-9, "{cost}");
}

#[tokio::test]
async fn agent_result_hides_cache_counts_under_pii() {
    let mut spec = spec_json(&budget(4, 30));
    spec["middleware"]["pii"] = email_pii("redact");
    let s = script(&spec, "return (await ctx.agent.lens('x')).usage;");

    let done = run_script(&s, FakeTransport::new(cached_reply), 4).await;

    let usage = done.outcome.output.expect("usage returned");
    assert_eq!(usage["input_tokens"], 10, "{usage}");
    assert_eq!(usage["output_tokens"], 5, "{usage}");
    assert_eq!(usage["total_tokens"], 15, "{usage}");
    assert!(usage.get("cache_read_tokens").is_none(), "{usage}");
    assert!(usage.get("cache_write_tokens").is_none(), "{usage}");
}

/// Forwards to the real agent executor and keeps each node output it returns.
struct NodeOutputTap {
    inner: AgentExecutor,
    outputs: Mutex<Vec<Value>>,
}

#[async_trait::async_trait]
impl NodeExecutor for NodeOutputTap {
    async fn execute(
        &self,
        run_id: &str,
        id: &str,
        req: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        let resp = self.inner.execute(run_id, id, req).await?;
        self.outputs.lock().expect("lock").push(resp.output.clone());
        Ok(resp)
    }
}

/// The parent `lens` asks `child` once, then answers; only the child's reply reports cache counts.
fn pii_child_cache_transport() -> Arc<FakeTransport> {
    FakeTransport::new(|request| {
        if request.model.as_ref() == "child-model" {
            return cached_reply(request);
        }
        let answered = request
            .messages
            .iter()
            .any(|message| matches!(message, crate::llm::OrnoChatMessage::ToolResult { .. }));
        if answered {
            return Ok(text_reply("parent done"));
        }
        let mut reply = text_reply("");
        reply.finish_reason = Some("tool_calls".to_string());
        reply.tool_calls = vec![crate::llm::OrnoChatToolCall {
            call_id: "child-call".to_string(),
            fn_name: "subagent_child".to_string(),
            fn_arguments: json!({ "prompt": "child input" }),
        }];
        Ok(reply)
    })
}

#[tokio::test]
async fn pii_child_cache_counts_stay_out_of_a_plain_parent_result_and_tape() {
    let mut spec = spec_json(&budget(4, 30));
    spec["agents"]["child"] = spec["agents"]["lens"].clone();
    spec["agents"]["child"]["model"] = json!("child-model");
    spec["agents"]["child"]["middleware"]["pii"] = email_pii("redact");
    spec["agents"]["lens"]["allowed_tools"] = json!(["subagent.child"]);
    spec["agents"]["lens"]["policy"]["max_subagent_depth"] = json!(1);
    spec["agents"]["lens"]["policy"]["max_iterations"] = json!(2);
    spec["agents"]["lens"]["policy"]["max_tool_calls"] = json!(1);
    let s = script(
        &spec,
        "return (await ctx.agent.lens('parent input')).usage;",
    );
    let transport = pii_child_cache_transport();
    let sink: Arc<dyn EventSink> = Arc::new(InMemorySink::new());
    let tap = Arc::new(NodeOutputTap {
        inner: test_agent_executor(transport.clone(), &sink, false, &s.spec),
        outputs: Mutex::new(Vec::new()),
    });
    let recording = s.dir.path().join("pii-child.ndjson");
    let setup = TapeSetup {
        record_to: Some(recording.clone()),
        agent_executor: Some(tap.clone()),
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, transport.clone(), 1, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(
        transport.prompts().len(),
        3,
        "parent, child, then parent again"
    );
    // Three 10 + 5 turns; the child's cache counts reveal shared prefixes, so none surface.
    assert_eq!(
        done.outcome.output,
        Some(json!({ "input_tokens": 30, "output_tokens": 15, "total_tokens": 45 }))
    );
    let outputs = tap.outputs.lock().expect("lock").clone();
    let [output] = outputs.as_slice() else {
        panic!("one parent agent call: {outputs:?}");
    };
    let total = &output["total_usage"];
    assert_eq!(total["total_tokens"], 45, "{total}");
    for field in ["cache_read_tokens", "cache_write_tokens"] {
        assert!(
            total.get(field).is_none_or(|count| count == 0),
            "{field} in {total}"
        );
    }
    let entry = read_tape::<Value>(&recording)
        .expect("read recording")
        .into_iter()
        .find(|line| line["type"] == "call")
        .expect("recorded agent call");
    assert_eq!(
        entry["usage"],
        json!({ "total_tokens": 45, "input_tokens": 30, "output_tokens": 15 })
    );
}

/// Echoes the prompt and reports that the endpoint received `high`.
struct HighEffortTransport;

#[async_trait::async_trait]
impl LlmTransport for HighEffortTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        Ok(text_reply(&format!("echo: {}", req.prompt)))
    }

    async fn resolve_effort(
        &self,
        req: &LlmRequest,
        _policy: &crate::llm::DestinationPolicy,
    ) -> Option<crate::llm::EffortResolution> {
        req.effort.map(|requested| crate::llm::EffortResolution {
            requested,
            resolved: Some("high".to_string()),
        })
    }
}

#[rstest::rstest]
#[case::substituted(Some("XHIGH"), true, json!({ "requested": "XHIGH", "resolved": "high" }))]
#[case::endpoint_default(Some("HIGH"), false, json!({ "requested": "HIGH", "resolved": null }))]
#[case::no_effort(None, false, Value::Null)]
#[tokio::test]
async fn agent_result_effort_reports_the_requested_and_resolved_level(
    #[case] effort: Option<&str>,
    #[case] resolving: bool,
    #[case] expected: Value,
) {
    let mut spec = spec_json(&budget(4, 30));
    if let Some(effort) = effort {
        spec["agents"]["lens"]["effort"] = json!(effort);
    }
    let s = script(
        &spec,
        "const r = await ctx.agent.lens('x'); return { effort: r.effort ?? null };",
    );
    let setup = TapeSetup {
        agent_executor: resolving.then(|| {
            Arc::new(AgentExecutor::with_defaults(
                Arc::new(HighEffortTransport),
                Arc::new(InMemorySink::new()),
            )) as Arc<dyn NodeExecutor>
        }),
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, FakeTransport::echo(), 4, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(done.outcome.output, Some(json!({ "effort": expected })));
}

#[rstest::rstest]
#[case::run_default("run", "await ctx.agent.lens('one'); return 1;", 1)]
#[case::agent_scope("lens", "await ctx.agent.lens('one'); return 1;", 1)]
#[case::other_agent_has_pii(
    "lens",
    "await ctx.agent.plain('one'); await ctx.agent.lens('two'); return 1;",
    2
)]
#[tokio::test]
async fn run_finished_usage_omits_cache_counts_when_pii_is_active(
    #[case] pii_scope: &str,
    #[case] body: &str,
    #[case] calls: u64,
) {
    let mut spec = spec_json(&budget(4, 30));
    // `plain` has no pii of its own; its cache counts must still stay off the run total.
    spec["agents"]["plain"] = spec["agents"]["lens"].clone();
    if pii_scope == "run" {
        spec["middleware"]["pii"] = email_pii("redact");
    } else {
        spec["agents"][pii_scope]["middleware"]["pii"] = email_pii("redact");
    }
    let s = script(&spec, body);

    let done = run_script(&s, FakeTransport::new(cached_reply), 4).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    // Cache counts reveal shared prompt prefixes, as on `llm_response_received`.
    assert_eq!(
        run_finished(&done)["usage"],
        json!({
            "input_tokens": 10 * calls,
            "output_tokens": 5 * calls,
            "total_tokens": 15 * calls,
        })
    );
}

#[cfg(unix)]
#[tokio::test(start_paused = true)]
async fn runner_preserves_shell_timeout_reply_and_terminal_failure() {
    use crate::node::shell::tests::{SHELL_DEADLINE_FIXTURE, run_past_shell_deadline};

    let dir = TempDir::new().expect("timeout fixture");
    let limit = Duration::from_secs(1);
    let mut spec = spec_json(&budget(1, 15));
    spec["commands"]["slow"] = json!({
        "argv": ["sh", "-c", SHELL_DEADLINE_FIXTURE, "sh", dir.path()],
        "timeout_secs": limit.as_secs(),
    });
    let s = script(&spec, "return await ctx.cmd.slow();");

    let run = Box::pin(run_script(&s, FakeTransport::echo(), 1));
    let done = run_past_shell_deadline(dir.path(), limit, run).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(done.outcome.failed_nodes, ["slow#1"]);
    assert_eq!(
        done.outcome.output,
        Some(json!({
            "stdout": "partial-out\n",
            "stderr": "partial-err\n",
            "exit_code": null,
            "signal": null,
            "timed_out": true,
            "ok": false,
        }))
    );
    let terminal: Vec<_> = done
        .events
        .iter()
        .map(|envelope| &envelope["event"])
        .filter(|event| {
            matches!(
                event["type"].as_str(),
                Some("node_timed_out" | "node_finished")
            )
        })
        .collect();
    let [timeout, finished] = terminal.as_slice() else {
        panic!("expected one timeout and one terminal event: {terminal:?}");
    };
    assert_eq!(timeout["node_id"], "slow#1");
    assert_eq!(timeout["type"], "node_timed_out");
    assert_eq!(timeout["limit_secs"], 1);
    assert_eq!(finished["node_id"], "slow#1");
    assert_eq!(finished["type"], "node_finished");
    assert_eq!(finished["ok"], false);
    assert_eq!(finished["failure"]["kind"], "timed_out");
    assert_eq!(finished["failure"]["limit_secs"], 1);
    assert_eq!(finished["failure"]["stderr_tail"], "partial-err\n");
}

const RECORDED_EXTERNAL_ID: NonZeroU64 = NonZeroU64::new(1 << 32).unwrap();

#[tokio::test]
async fn recorded_external_call_uses_immediate_settlement() {
    let mut spec = spec_json(&budget(1, 15));
    spec["agents"]["lens"]["policy"]["max_tool_calls"] = json!(1);
    let fixture = script(&spec, "return null;");
    let tape = fixture.dir.path().join("recorded-external.ndjson");
    let transport = FakeTransport::new(|_| {
        let mut reply = text_reply("");
        reply.finish_reason = Some("tool_calls".to_string());
        reply.tool_calls = vec![crate::llm::OrnoChatToolCall {
            call_id: "denied".to_string(),
            fn_name: "NotAllowed".to_string(),
            fn_arguments: json!({}),
        }];
        Ok(reply)
    });

    let (recorded, live_reply) = run_recorded_external(
        &fixture,
        transport,
        TapeSetup {
            record_to: Some(tape.clone()),
            ..TapeSetup::default()
        },
    )
    .await;
    let failure = json!({
        "kind": "tool_denied", "tool_name": "NotAllowed",
        "reason_code": "not_listed",
        "reason": crate::events::failure::NOT_LISTED_REASON,
    });
    assert_eq!(live_reply.id, RECORDED_EXTERNAL_ID);
    assert!(!live_reply.ok);
    assert_eq!(live_reply.value["kind"], failure["kind"]);
    assert_eq!(live_reply.value["tool_name"], failure["tool_name"]);
    assert_eq!(live_reply.value["reason_code"], failure["reason_code"]);

    let lines: Vec<Value> = read_tape(&tape).expect("finished tape");
    let [header, call] = lines.as_slice() else {
        panic!("expected header and call: {lines:?}");
    };
    assert!(header.get("policy_digest").is_none());
    assert_eq!(call["node_id"], "lens#1");
    assert_eq!(call["failure"], failure);
    let event_count = call["events"].as_array().expect("captured events").len();
    assert_eq!(
        call["order"],
        json!((0..event_count + 2).collect::<Vec<_>>())
    );

    let (replayed, replay_reply) = run_recorded_external(
        &fixture,
        FakeTransport::new(|_| panic!("strict replay reached the model")),
        TapeSetup {
            replay: Some(ReplayTape::load(&tape, OnMiss::Fail).expect("load finished tape")),
            ..TapeSetup::default()
        },
    )
    .await;
    assert_eq!(replayed.events, recorded.events);
    assert_eq!(replayed.outcome.failed_nodes, ["lens#1"]);
    assert_eq!(replay_reply.id, live_reply.id);
    assert_eq!(replay_reply.ok, live_reply.ok);
    assert_eq!(replay_reply.value, live_reply.value);
}

async fn run_recorded_external(
    fixture: &Script,
    transport: Arc<FakeTransport>,
    tape: TapeSetup,
) -> (Finished, ExternalReply) {
    let (run, inputs) = TestRun::new(fixture, transport, RunnerConfig::default(), tape).await;
    let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
    let (settlements, mut candidates) = tokio::sync::mpsc::unbounded_channel();
    let (replies, mut reply_rx) = tokio::sync::mpsc::unbounded_channel();
    let call = sdk_lens_settlement_call(RECORDED_EXTERNAL_ID, settlements.clone())
        .with_immediate_replies(replies);
    events
        .send(ScriptEvent::Call(call))
        .expect("send recorded call");

    let mut executing = std::pin::pin!(
        run.runner
            .run_with(inputs, |_| Ok(ScriptRun::external(receiver)))
    );
    let reply = tokio::select! {
        outcome = &mut executing => panic!("runner ended before reply: {outcome:?}"),
        candidate = candidates.recv() => panic!("recorded call attempted FIFO admission: {}", candidate.is_some()),
        result = tokio::time::timeout(Duration::from_secs(5), reply_rx.recv()) => {
            result.expect("reply promptly").expect("immediate reply")
        },
    };
    let terminal: Vec<_> = run
        .memory
        .snapshot()
        .into_iter()
        .filter_map(|envelope| match envelope.event {
            Event::NodeFinished {
                node_id,
                failure,
                ok,
                ..
            } => Some((node_id, failure, ok)),
            _ => None,
        })
        .collect();
    assert!(
        matches!(
            terminal.as_slice(),
            [(node_id, Some(NodeFailure::ToolDenied { reason_code: crate::events::ToolDenialCode::NotListed, .. }), false)]
                if node_id == "lens#1"
        ),
        "{terminal:?}"
    );
    events
        .send(ScriptEvent::Finished(Ok(None)))
        .expect("finish external run");
    let outcome = tokio::time::timeout(Duration::from_secs(5), executing)
        .await
        .expect("external run finishes");
    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(outcome.failed_nodes, ["lens#1"]);
    assert!(reply_rx.try_recv().is_err(), "one immediate reply");
    assert!(
        candidates.try_recv().is_err(),
        "zero provisional candidates"
    );
    drop(settlements);
    (run.finish(fixture, outcome).await, reply)
}

const FIXTURE_DENIAL_CAP_BYTES: usize = 64;
const FIXTURE_DENIAL_REASON: &str = "fixture path is outside its roots";

struct LongNamedDenyingTool(String);

#[async_trait::async_trait]
impl crate::tool::ToolHandler for LongNamedDenyingTool {
    fn name(&self) -> &str {
        &self.0
    }

    fn description(&self) -> &str {
        "Refuses a fixture request."
    }

    fn schema(&self) -> Value {
        json!({ "type": "object" })
    }

    fn effect(&self) -> crate::tool::ToolEffect {
        crate::tool::ToolEffect::ReadOnly
    }

    async fn invoke(
        &self,
        _: crate::tool::ToolInvocation<'_>,
        _: Value,
    ) -> Result<String, crate::error::ToolError> {
        Err(crate::error::ToolError::Denied {
            code: crate::events::ToolDenialCode::OutsideRoots,
            reason: FIXTURE_DENIAL_REASON.to_string(),
        })
    }
}

fn real_agent_denial_script(tool_name: &str) -> Script {
    let mut spec = spec_json(&budget(1, 10));
    spec["agents"]["lens"]["policy"]["max_tool_calls"] = json!(1);
    let mut fixture = script(
        &spec,
        "try { await ctx.agent.lens('x'); }
         catch (e) { return { kind: e.kind, tool_name: e.tool_name, reason: e.reason,
                              reason_code: e.reason_code }; }",
    );
    // The embedded executor contributes a tool outside the script's builtin list.
    fixture
        .spec
        .agents
        .get_mut("lens")
        .expect("fixture agent")
        .allowed_tools = vec![tool_name.to_string()];
    fixture
}

fn real_agent_denial_transport() -> Arc<FakeTransport> {
    FakeTransport::new(|req| {
        let mut reply = text_reply("");
        reply.finish_reason = Some("tool_calls".to_string());
        reply.tool_calls = vec![crate::llm::OrnoChatToolCall {
            call_id: "fixture-denial".to_string(),
            fn_name: req.tools[0].name.clone(),
            fn_arguments: json!({}),
        }];
        Ok(reply)
    })
}

async fn run_real_agent_denial(
    fixture: &Script,
    transport: Arc<FakeTransport>,
    setup: TapeSetup,
) -> Finished {
    let config = RunnerConfig {
        max_output_bytes: FIXTURE_DENIAL_CAP_BYTES,
        ..RunnerConfig::default()
    };
    let (run, inputs) = TestRun::new(fixture, transport, config, setup).await;
    let outcome = run.runner.run(&fixture.vm, inputs).await;
    run.finish(fixture, outcome).await
}

fn assert_real_agent_denial_events(live: &Finished, loop_events: &InMemorySink, tool_name: &str) {
    use crate::events::ToolDenialCode;

    assert!(loop_events.snapshot().iter().any(|event| matches!(
        &event.event,
        Event::ToolDenied { tool_name: denied, reason_code: ToolDenialCode::OutsideRoots, terminal: true, .. }
            if denied == tool_name
    )));
    assert_eq!(live.outcome.failed_nodes, ["lens#1"]);
}

/// A failure excerpt fits `cap` bytes, keeps a whole UTF-8 prefix and hides the canary.
fn assert_bounded_excerpt(value: &Value, cap: usize) -> &str {
    let excerpt = value.as_str().expect("UTF-8 excerpt");
    assert!(
        excerpt.len() <= cap,
        "excerpt exceeds {cap} bytes: {excerpt:?}"
    );
    assert!(
        excerpt.contains('界'),
        "split or discarded the UTF-8 prefix: {excerpt:?}"
    );
    assert!(
        !excerpt.contains('\u{fffd}'),
        "split a UTF-8 character: {excerpt:?}"
    );
    assert!(
        !excerpt.contains(FAILURE_CANARY),
        "registered value was exposed"
    );
    excerpt
}

fn assert_real_agent_denial_recording(live: &Finished, tape: &std::path::Path) {
    let live_reply = live.outcome.output.as_ref().expect("caught typed denial");
    assert_eq!(live_reply["kind"], "tool_denied");
    assert_eq!(live_reply["reason_code"], "outside_roots");
    assert_eq!(live_reply["reason"], FIXTURE_DENIAL_REASON);
    let excerpt = assert_bounded_excerpt(&live_reply["tool_name"], FIXTURE_DENIAL_CAP_BYTES);
    assert!(
        excerpt.starts_with("tool-***-界"),
        "redacted UTF-8 prefix: {excerpt:?}"
    );

    let terminal = live
        .events
        .iter()
        .map(|envelope| &envelope["event"])
        .find(|event| event["type"] == "node_finished")
        .expect("live terminal event");
    assert_eq!(terminal["node_id"], "lens#1");
    assert_eq!(terminal["ok"], false);
    assert_eq!(&terminal["failure"], live_reply);

    let tape_lines: Vec<Value> = read_tape(tape).expect("finished recording");
    let [_, call] = tape_lines.as_slice() else {
        panic!("expected one finished call in the recording");
    };
    assert_eq!(call["node_id"], "lens#1");
    assert_eq!(&call["failure"], live_reply);
    for key in ["kind", "tool_name", "reason", "reason_code"] {
        assert_eq!(call["result"]["rejected"][key], live_reply[key]);
    }
}

#[tokio::test]
async fn a_real_agent_denial_stays_redacted_and_bounded_through_strict_replay() {
    let tool_name = format!("tool-{FAILURE_CANARY}-{}", "界".repeat(28));
    let fixture = real_agent_denial_script(&tool_name);
    let model = real_agent_denial_transport();
    let loop_events = Arc::new(InMemorySink::new());
    let agent = LoopAgent::new(LoopAgentConfig {
        transport: model.clone(),
        sink: loop_events.clone(),
        redactor: Arc::default(),
        body_excerpt_max_bytes: FIXTURE_DENIAL_CAP_BYTES,
        tools: vec![Arc::new(LongNamedDenyingTool(tool_name.clone()))],
    });
    let redactor = Arc::new(Redactor::default());
    redactor.register(FAILURE_CANARY);
    let tape = fixture.dir.path().join("denial.ndjson");

    let live = run_real_agent_denial(
        &fixture,
        model.clone(),
        TapeSetup {
            record_to: Some(tape.clone()),
            redactor: Some(redactor.clone()),
            agent_executor: Some(Arc::new(AgentExecutor::from_agent(Arc::new(agent)))),
            ..TapeSetup::default()
        },
    )
    .await;
    assert!(live.outcome.ok, "{:?}", live.outcome.error);
    assert_eq!(model.prompts(), ["x"]);
    assert_real_agent_denial_events(&live, &loop_events, &tool_name);
    assert_real_agent_denial_recording(&live, &tape);

    let offline = run_real_agent_denial(
        &fixture,
        FakeTransport::new(|_| panic!("strict replay reached the model")),
        TapeSetup {
            replay: Some(ReplayTape::load(&tape, OnMiss::Fail).expect("load finished recording")),
            redactor: Some(redactor),
            ..TapeSetup::default()
        },
    )
    .await;
    assert!(offline.outcome.ok, "{:?}", offline.outcome.error);
    assert_eq!(offline.outcome.output, live.outcome.output);
    assert_eq!(offline.outcome.failed_nodes, live.outcome.failed_nodes);
    assert_eq!(offline.events, live.events);
}

#[tokio::test]
async fn a_typed_denial_preserves_its_reason_code_and_bounds_both_utf8_excerpts() {
    struct RefusingAgent;

    #[async_trait::async_trait]
    impl NodeExecutor for RefusingAgent {
        async fn execute(
            &self,
            _run_id: &str,
            node_id: &str,
            _: NodeRequest,
        ) -> Result<NodeResponse, NodeError> {
            Err(NodeError::Execution {
                id: node_id.to_string(),
                source: Box::new(AgentError::Tool {
                    name: format!("tool-{FAILURE_CANARY}-{}", "界".repeat(50)),
                    source: crate::error::ToolError::Denied {
                        code: crate::events::ToolDenialCode::OutsideRoots,
                        reason: format!("reason-{FAILURE_CANARY}-{}", "界".repeat(50)),
                    },
                }),
            })
        }
    }

    let s = script(
        &spec_json(&budget(1, 10)),
        "try { await ctx.agent.lens('x'); }
         catch (e) { return { tool_name: e.tool_name, reason: e.reason, reason_code: e.reason_code }; }",
    );
    let redactor = Arc::new(Redactor::default());
    redactor.register(FAILURE_CANARY);
    let (run, inputs) = TestRun::new(
        &s,
        FakeTransport::new(|_| panic!("custom denial dispatched a model call")),
        RunnerConfig {
            max_output_bytes: 31,
            ..RunnerConfig::default()
        },
        TapeSetup {
            redactor: Some(redactor),
            agent_executor: Some(Arc::new(RefusingAgent)),
            ..TapeSetup::default()
        },
    )
    .await;
    let outcome = run.runner.run(&s.vm, inputs).await;
    let value = outcome.output.expect("caught typed denial");
    assert_eq!(value["reason_code"], "outside_roots");
    for key in ["tool_name", "reason"] {
        assert_bounded_excerpt(&value[key], 31);
    }
}

// BEGIN U11 nested callback cutoff pairing
mod u11_nested_cutoff {
    use std::io::{Error, ErrorKind};

    use async_trait::async_trait;
    use tokio::sync::Notify;

    use crate::agent::loop_agent::tests::helpers::{
        assert_paired_agent_replies, failed_descendant_lifecycle,
    };
    use crate::agent::{Agent, AgentRequest, AgentRun};
    use crate::error::ToolError;
    use crate::llm::OrnoChatToolCall;
    use crate::tool::{CallbackHub, CallbackToolHandler};

    use super::*;

    struct ObservedRootAgent {
        inner: Arc<LoopAgent>,
        settled: Arc<Notify>,
    }

    #[async_trait]
    impl Agent for ObservedRootAgent {
        async fn run(&self, run_id: &str, node_id: &str, req: AgentRequest) -> AgentRun {
            let run = self.inner.run(run_id, node_id, req).await;
            let Err(AgentError::Tool {
                source: ToolError::Invocation { source, .. },
                ..
            }) = &run.result
            else {
                panic!(
                    "expected the callback refusal at the root: {:?}",
                    run.result
                );
            };
            assert_eq!(
                source.downcast_ref::<Error>().map(Error::kind),
                Some(ErrorKind::BrokenPipe)
            );
            self.settled.notify_one();
            run
        }
    }

    fn fixture() -> Script {
        let mut spec = spec_json(&budget(1, 20));
        spec["agents"] = json!({
            "lens": agent_cfg(Some("root")),
            "middle": agent_cfg(Some("middle")),
            "leaf": agent_cfg(Some("leaf")),
        });
        for (i, (agent, tool)) in [
            ("lens", "subagent.middle"),
            ("middle", "subagent.leaf"),
            ("leaf", "callback.lookup"),
        ]
        .into_iter()
        .enumerate()
        {
            spec["agents"][agent]["allowed_tools"] = json!([tool]);
            spec["agents"][agent]["policy"]["max_subagent_depth"] = json!(2 - i);
            spec["agents"][agent]["policy"]["max_tool_calls"] = json!(3 - i);
        }
        spec["callback_tools"]["lookup"] = json!({"description":"Look up a fixture.","input_schema":{"type":"object"},"effect":"read_only"});
        script(
            &spec,
            "try { await ctx.agent.lens('x'); } catch (e) { return e.kind; }",
        )
    }

    fn model() -> Arc<FakeTransport> {
        FakeTransport::new(|req| {
            let (tool, args) = match req.system.as_deref() {
                Some("root") => ("subagent_middle", json!({"prompt":"delegate"})),
                Some("middle") => ("subagent_leaf", json!({"prompt":"delegate"})),
                Some("leaf") => ("callback_lookup", json!({})),
                other => panic!("unexpected model request {other:?}"),
            };
            Ok(LlmResponse::tool_calls(vec![OrnoChatToolCall {
                call_id: tool.into(),
                fn_name: tool.into(),
                fn_arguments: args,
            }]))
        })
    }

    #[derive(Default)]
    struct LeafTerminalGate {
        events: InMemorySink,
        parked: Notify,
        release: Notify,
    }

    #[async_trait]
    impl EventSink for LeafTerminalGate {
        async fn record(&self, event: Event) {
            if matches!(&event, Event::LlmRequestFailed { model, .. } if model == "fixture-leaf") {
                self.parked.notify_one();
                self.release.notified().await;
            }
            self.events.record(event).await;
        }
    }

    #[derive(Clone, Copy)]
    enum RunnerCutoff {
        CancelCall,
        CallTimeout,
        RunTimeout,
    }

    fn backpressured_runner(
        sink: Arc<dyn EventSink>,
        budget_secs: u64,
    ) -> (ScriptRunner, ScriptRunInputs) {
        let mut spec = fixture().spec.to_plan_value().expect("plan serializes");
        spec["budget"] = budget(2, budget_secs);
        spec["agents"]["witness"] = agent_cfg(Some("witness"));
        spec["agents"]["leaf"]["model"] = json!("fixture-leaf");
        spec["agents"]["leaf"]["allowed_tools"] = json!([]);
        let script = script(&spec, "return null;");
        let transport = FakeTransport::new(|req| {
            let tool = match req.system.as_deref() {
                Some("root") => "subagent_middle",
                Some("middle") => "subagent_leaf",
                Some("leaf") => return Err(LlmError::Rejected("synthetic leaf failure".into())),
                Some("witness") => return Ok(text_reply("slot available")),
                other => panic!("unexpected request: {other:?}"),
            };
            Ok(LlmResponse::tool_calls(vec![OrnoChatToolCall {
                call_id: tool.into(),
                fn_name: tool.into(),
                fn_arguments: json!({"prompt": "delegate"}),
            }]))
        });
        let (agent, middleware) = test_loop_agent(transport, &sink, &script.spec, vec![]);
        let mut registry = NodeRegistry::new();
        registry.register(
            "agent",
            Arc::new(AgentExecutor::from_agent(agent).with_middleware(middleware)),
        );
        let runner = ScriptRunner::new(
            sink,
            Arc::new(registry),
            Arc::new(Redactor::default()),
            RunnerConfig {
                max_parallel_calls: 1,
                ..RunnerConfig::default()
            },
        );
        let inputs = ScriptRunInputs {
            run_id: "run_test".into(),
            spec: Arc::new(script.spec),
            env: BTreeMap::new(),
            clock_ms: 0.0,
            plan_value: spec,
            tape: ScriptTape::default(),
            started_at: Instant::now(),
        };
        (runner, inputs)
    }

    #[rstest::rstest]
    #[case::explicit_cancel(RunnerCutoff::CancelCall, "cancelled")]
    #[case::call_timeout(RunnerCutoff::CallTimeout, "timed_out")]
    #[case::run_timeout(RunnerCutoff::RunTimeout, "cancelled")]
    #[tokio::test]
    async fn repair2_runner_cutoff_preserves_a_backpressured_child_terminal(
        #[case] cutoff: RunnerCutoff,
        #[case] reply_kind: &str,
    ) {
        let run_timeout = matches!(cutoff, RunnerCutoff::RunTimeout);
        let budget_secs = if run_timeout { 2 } else { 20 };
        let sink = Arc::new(LeafTerminalGate::default());
        let (runner, inputs) = backpressured_runner(sink.clone(), budget_secs);
        let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
        let (replies, mut reply) = tokio::sync::mpsc::unbounded_channel();
        let (handle, signal) = crate::agent::cancel_pair();
        let mut call = sdk_lens_call(1, 1, &replies).with_controls(crate::node::CallControls {
            cancel: Some(signal),
            ..crate::node::CallControls::default()
        });
        if matches!(cutoff, RunnerCutoff::CallTimeout) {
            call.payload["timeout_secs"] = json!(1);
        }
        events.send(ScriptEvent::Call(call)).expect("queue call");
        let host = async {
            sink.parked.notified().await;
            if !matches!(cutoff, RunnerCutoff::CallTimeout) {
                handle.cancel();
            }
            if run_timeout {
                tokio::time::pause();
                // The driver drops the script receiver when it takes the run cutoff.
                events.closed().await;
                sink.release.notify_one();
                return None;
            }
            let mut witness = sdk_lens_call(2, 1, &replies);
            witness.name = "witness".into();
            events
                .send(ScriptEvent::Call(witness))
                .expect("queue witness");
            let progress = tokio::time::timeout(Duration::from_secs(3), reply.recv()).await;
            sink.release.notify_one();
            let answers = if matches!(&progress, Ok(Some(answer)) if answer.id == fixture_id(2)) {
                let answer = reply
                    .recv()
                    .await
                    .expect("affected node replied after release");
                let published = sink.events.snapshot().iter().any(|entry| {
                    matches!(
                        &entry.event, Event::NodeFinished { node_id, .. } if node_id == "lens#1"
                    )
                });
                Some((answer, published))
            } else {
                None
            };
            events
                .send(ScriptEvent::Finished(Ok(None)))
                .expect("end the call driver");
            Some((progress, answers))
        };
        let (outcome, answer) = tokio::time::timeout(Duration::from_secs(8), async {
            tokio::join!(
                biased;
                runner.run_with(inputs, |_| Ok(ScriptRun::external(receiver))),
                host
            )
        })
        .await
        .expect("runner and finite sink gate settle");

        if let Some((progress, answers)) = answer {
            let witness = progress
                .expect("a second call must get the sole execution slot while publication is held")
                .expect("the driver answers the witness");
            assert_eq!(
                witness.id,
                fixture_id(2),
                "the affected reply waits for terminal publication"
            );
            assert!(witness.ok, "{witness:?}");
            assert_eq!(witness.value["text"], "slot available");
            let (answer, published) = answers.expect("affected reply and publication");
            assert!(published, "node publication precedes its reply");
            assert_eq!(answer.id, fixture_id(1));
            assert!(!answer.ok);
            assert_eq!(answer.value["kind"], reply_kind);
            assert!(outcome.ok, "{outcome:?}");
        } else {
            assert!(
                matches!(
                    outcome.error,
                    Some(RunFailure::BudgetExceeded {
                        budget_kind: BudgetKind::WallClock
                    })
                ),
                "{outcome:?}"
            );
        }
        assert_leaf_terminal_order(&sink.events.snapshot());
    }

    fn assert_leaf_terminal_order(events: &[crate::events::EventEnvelope]) {
        assert_eq!(
            failed_descendant_lifecycle(events, "run_test", "lens#1"),
            [
                ("start", "middle", 1),
                ("start", "leaf", 2),
                ("failure", "leaf", 2),
                ("failure", "middle", 1),
            ]
        );
        let terminal_order: Vec<_> = events
            .iter()
            .filter_map(|entry| match &entry.event {
                Event::LlmRequestStarted {
                    run_id,
                    node_id,
                    model,
                    ..
                } if model == "fixture-leaf" => {
                    assert_eq!((run_id.as_str(), node_id.as_str()), ("run_test", "lens#1"));
                    Some("leaf LLM start")
                },
                Event::LlmRequestFailed {
                    run_id,
                    node_id,
                    model,
                    ..
                } if model == "fixture-leaf" => {
                    assert_eq!((run_id.as_str(), node_id.as_str()), ("run_test", "lens#1"));
                    Some("leaf LLM failure")
                },
                Event::SubagentFailed { child_agent, .. } if child_agent == "leaf" => Some("leaf"),
                Event::SubagentFailed { child_agent, .. } if child_agent == "middle" => {
                    Some("middle")
                },
                Event::NodeFinished {
                    node_id, ok: false, ..
                } if node_id == "lens#1" => Some("node"),
                Event::RunFinished { .. } => Some("run"),
                _ => None,
            })
            .collect();
        assert_eq!(
            terminal_order,
            [
                "leaf LLM start",
                "leaf LLM failure",
                "leaf",
                "middle",
                "node",
                "run"
            ]
        );
    }

    #[tokio::test]
    async fn cutoff_releases_each_nested_failure_once_after_the_callback_is_refused() {
        let script = fixture();
        let transport = model();
        let (hub, mut calls) = CallbackHub::new();
        let lookup =
            CallbackToolHandler::new("lookup", &script.spec.callback_tools["lookup"], hub.clone());
        let sink = Arc::new(InMemorySink::new());
        let event_sink: Arc<dyn EventSink> = sink.clone();
        let (agent, middleware) = test_loop_agent(
            transport.clone(),
            &event_sink,
            &script.spec,
            vec![Arc::new(lookup)],
        );
        let settled = Arc::new(Notify::new());
        let root = Arc::new(ObservedRootAgent {
            inner: agent,
            settled: settled.clone(),
        });
        let (run, inputs) = TestRun::new(
            &script,
            transport,
            RunnerConfig::default(),
            TapeSetup {
                agent_executor: Some(Arc::new(
                    AgentExecutor::from_agent(root).with_middleware(middleware),
                )),
                ..TapeSetup::default()
            },
        )
        .await;

        let host = async {
            let call = calls.recv().await.expect("the leaf queues a callback");
            assert_eq!(call.agent_node_id, "lens#1");
            let cutoff = hub.close_dispatch();
            settled.notified().await;
            assert_eq!(
                failed_descendant_lifecycle(&sink.snapshot(), "run_test", "lens#1"),
                [("start", "middle", 1), ("start", "leaf", 2)],
            );
            cutoff.seal_admission();
            cutoff.release().await;
        };
        let (outcome, ()) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(run.runner.run(&script.vm, inputs), host)
        })
        .await
        .expect("cutoff settles");
        assert!(outcome.ok, "{:?}", outcome.error);
        assert_eq!(outcome.output, Some(json!("executor_error")));
        let events = sink.snapshot();
        assert_eq!(
            failed_descendant_lifecycle(&events, "run_test", "lens#1"),
            [
                ("start", "middle", 1),
                ("start", "leaf", 2),
                ("failure", "leaf", 2),
                ("failure", "middle", 1),
            ]
        );
        assert_paired_agent_replies(&events, "run_test", "lens#1", 3);
    }
    // Begin nested callback lifecycle tests

    fn sdk_callback_runner(
        sink: Arc<dyn EventSink>,
        hub: Arc<CallbackHub>,
        wrap: impl FnOnce(Arc<LoopAgent>) -> Arc<dyn Agent>,
    ) -> (ScriptRunner, ScriptRunInputs) {
        let script = fixture();
        let lookup = CallbackToolHandler::new("lookup", &script.spec.callback_tools["lookup"], hub);
        let (agent, middleware) =
            test_loop_agent(model(), &sink, &script.spec, vec![Arc::new(lookup)]);
        let mut registry = NodeRegistry::new();
        registry.register(
            "agent",
            Arc::new(AgentExecutor::from_agent(wrap(agent)).with_middleware(middleware)),
        );
        let runner = ScriptRunner::new(
            sink,
            Arc::new(registry),
            Arc::new(Redactor::default()),
            RunnerConfig::default(),
        );
        let inputs = ScriptRunInputs {
            run_id: "run_test".into(),
            plan_value: script.spec.to_plan_value().expect("plan serializes"),
            spec: Arc::new(script.spec),
            env: BTreeMap::new(),
            clock_ms: 0.0,
            tape: ScriptTape::default(),
            started_at: Instant::now(),
        };
        (runner, inputs)
    }

    fn assert_callback_agent_terminals(sink: &InMemorySink) {
        let events = sink.snapshot();
        assert_eq!(
            failed_descendant_lifecycle(&events, "run_test", "lens#1"),
            [
                ("start", "middle", 1),
                ("start", "leaf", 2),
                ("failure", "leaf", 2),
                ("failure", "middle", 1),
            ]
        );
        assert_paired_agent_replies(&events, "run_test", "lens#1", 3);
        let order: Vec<_> = events
            .iter()
            .filter_map(|entry| match &entry.event {
                Event::SubagentFailed { child_agent, .. } => Some(child_agent.as_str()),
                Event::NodeFinished { node_id, ok, .. } => {
                    assert_eq!(node_id, "lens#1");
                    assert!(!ok);
                    Some("node")
                },
                Event::RunFinished { .. } => Some("run"),
                _ => None,
            })
            .collect();
        assert_eq!(order, ["leaf", "middle", "node", "run"]);
    }

    #[track_caller]
    fn assert_wall_clock_timeout(outcome: &ScriptRunOutcome) {
        assert!(
            matches!(
                outcome.error,
                Some(RunFailure::BudgetExceeded {
                    budget_kind: BudgetKind::WallClock
                })
            ),
            "{outcome:?}"
        );
    }

    #[derive(Default)]
    struct RootTerminalGate {
        events: InMemorySink,
        parked: Notify,
        resume: Notify,
    }

    impl RootTerminalGate {
        async fn release_cutoff(&self, cutoff: crate::tool::DispatchCutoff) -> bool {
            let release = cutoff.release();
            tokio::pin!(release);
            // Poll release first if it and the parked node write are both ready.
            let released_early = tokio::select! {
                biased;
                () = &mut release => {
                    self.parked.notified().await;
                    true
                }
                () = self.parked.notified() => false,
            };
            self.resume.notify_one();
            if !released_early {
                release.await;
            }
            released_early
        }
    }

    #[async_trait]
    impl EventSink for RootTerminalGate {
        async fn record(&self, event: Event) {
            if matches!(&event, Event::NodeFinished { node_id, .. } if node_id == "lens#1") {
                self.parked.notify_one();
                self.resume.notified().await;
            }
            self.events.record(event).await;
        }
    }

    struct CutoffWitness {
        root: ObservedRootAgent,
        runner_cancel: tokio::sync::mpsc::UnboundedSender<CancelSignal>,
    }

    #[async_trait]
    impl Agent for CutoffWitness {
        async fn run(&self, run_id: &str, node_id: &str, req: AgentRequest) -> AgentRun {
            self.runner_cancel
                .send(AgentPublications::runner_cancel().expect("runner owns cancellation"))
                .expect("the SDK host observes the cutoff");
            self.root.run(run_id, node_id, req).await
        }
    }

    #[tokio::test(start_paused = true)]
    async fn repair3_run_timeout_pairs_children_while_sdk_callback_release_is_held() {
        let (hub, mut callbacks) = CallbackHub::new();
        let sink = Arc::new(RootTerminalGate::default());
        let settled = Arc::new(Notify::new());
        let (runner_cancel, mut cancelled) = tokio::sync::mpsc::unbounded_channel();
        let (runner, inputs) = sdk_callback_runner(sink.clone(), hub.clone(), |inner| {
            Arc::new(CutoffWitness {
                root: ObservedRootAgent {
                    inner,
                    settled: settled.clone(),
                },
                runner_cancel,
            })
        });
        let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
        let (replies, _reply) = tokio::sync::mpsc::unbounded_channel();
        events
            .send(ScriptEvent::Call(sdk_lens_call(1, 1, &replies)))
            .expect("queue the SDK call");
        let host = async {
            let call = callbacks.recv().await.expect("the leaf queues a callback");
            hub.mark_sent(call.id);
            let cutoff = hub.close_dispatch();
            hub.finish_dispatch();
            settled.notified().await;
            cutoff.seal_admission();
            cancelled
                .recv()
                .await
                .expect("observe the runner's cancellation at the node")
                .cancelled()
                .await;
            // The paused clock lets ready cutoff work run while release stays closed.
            tokio::time::sleep(Duration::from_millis(1)).await;
            assert_eq!(
                failed_descendant_lifecycle(&sink.events.snapshot(), "run_test", "lens#1"),
                [("start", "middle", 1), ("start", "leaf", 2)],
                "child failures wait for SDK release after the run deadline",
            );
            sink.release_cutoff(cutoff).await
        };
        let (outcome, released_early) = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(
                runner.run_with(inputs, |_| Ok(ScriptRun::external(receiver))),
                host
            )
        })
        .await
        .expect("the timeout and SDK release both settle");

        assert_callback_agent_terminals(&sink.events);
        assert!(
            !released_early,
            "SDK release must wait for the root node terminal event to be recorded"
        );
        assert_wall_clock_timeout(&outcome);
    }

    struct AgentWithOwnCancel {
        inner: Arc<LoopAgent>,
        cancel: CancelSignal,
    }

    #[async_trait]
    impl Agent for AgentWithOwnCancel {
        async fn run(&self, run_id: &str, node_id: &str, mut req: AgentRequest) -> AgentRun {
            req.cancel = Some(self.cancel.clone());
            let run = self.inner.run(run_id, node_id, req).await;
            assert!(
                matches!(run.result, Err(AgentError::Cancelled)),
                "{:?}",
                run.result
            );
            run
        }
    }

    #[rstest::rstest]
    #[case::wrapper_signal(true)]
    #[case::runner_deadline(false)]
    #[tokio::test(start_paused = true)]
    async fn repair3_either_cancel_source_stops_a_wrapped_loop_with_a_parked_delegate(
        #[case] cancel_wrapper: bool,
    ) {
        let (handle, cancel) = crate::agent::cancel_pair();
        let (hub, mut callbacks) = CallbackHub::new();
        let sink = Arc::new(InMemorySink::new());
        let (runner, inputs) = sdk_callback_runner(sink.clone(), hub.clone(), |inner| {
            Arc::new(AgentWithOwnCancel { inner, cancel })
        });
        let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
        let (replies, mut reply) = tokio::sync::mpsc::unbounded_channel();
        events
            .send(ScriptEvent::Call(sdk_lens_call(1, 1, &replies)))
            .expect("queue the SDK call");
        let host = async {
            let call = callbacks
                .recv()
                .await
                .expect("the leaf parks on its callback");
            assert!(hub.is_pending(call.id));
            if cancel_wrapper {
                handle.cancel();
                let answer = tokio::time::timeout(Duration::from_secs(1), reply.recv())
                    .await
                    .expect("the wrapper's signal cancels the parked loop before the run deadline")
                    .expect("the SDK call receives a reply");
                assert!(!answer.ok);
                assert_eq!(answer.value["kind"], "cancelled");
                events
                    .send(ScriptEvent::Finished(Ok(None)))
                    .expect("the SDK run is still active");
            } else {
                events.closed().await;
            }
            call.id
        };
        let (outcome, callback_id) = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(
                runner.run_with(inputs, |_| Ok(ScriptRun::external(receiver))),
                host
            )
        })
        .await
        .expect("the parked delegate stops");

        if cancel_wrapper {
            assert!(outcome.ok, "{outcome:?}");
        } else {
            assert_wall_clock_timeout(&outcome);
        }
        assert!(
            !hub.is_pending(callback_id),
            "cancellation clears the pending callback entry"
        );
        assert_callback_agent_terminals(&sink);
    }
    // Begin U11 repair 4 callback drain regressions
    struct RefusalOnTimeout {
        root: ObservedRootAgent,
        returned: Arc<Notify>,
    }

    #[async_trait]
    impl Agent for RefusalOnTimeout {
        async fn run(&self, run_id: &str, node_id: &str, req: AgentRequest) -> AgentRun {
            let cancel = AgentPublications::runner_cancel().expect("runner owns cancellation");
            let run = self.root.run(run_id, node_id, req).await;
            // Return the already classified refusal on the deadline's cooperative poll.
            cancel.cancelled().await;
            self.returned.notify_one();
            run
        }
    }

    #[tokio::test(start_paused = true)]
    async fn repair4_call_timeout_retains_the_accepted_refusal_through_root_publication() {
        let (hub, mut callbacks) = CallbackHub::new();
        let sink = Arc::new(RootTerminalGate::default());
        let settled = Arc::new(Notify::new());
        let returned = Arc::new(Notify::new());
        let (runner, inputs) = sdk_callback_runner(sink.clone(), hub.clone(), |inner| {
            Arc::new(RefusalOnTimeout {
                root: ObservedRootAgent {
                    inner,
                    settled: settled.clone(),
                },
                returned: returned.clone(),
            })
        });
        let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
        let (replies, mut reply) = tokio::sync::mpsc::unbounded_channel();
        let mut call = sdk_lens_call(1, 1, &replies);
        call.payload["timeout_secs"] = json!(1);
        events
            .send(ScriptEvent::Call(call))
            .expect("queue the call");

        let host = async {
            let call = callbacks.recv().await.expect("the leaf queues a callback");
            hub.mark_sent(call.id);
            let cutoff = hub.close_dispatch();
            hub.finish_dispatch();
            settled.notified().await;
            cutoff.seal_admission();
            returned.notified().await;
            assert_eq!(
                failed_descendant_lifecycle(&sink.events.snapshot(), "run_test", "lens#1"),
                [("start", "middle", 1), ("start", "leaf", 2)],
                "descendant failures wait for SDK release after the call deadline",
            );
            let released_early = sink.release_cutoff(cutoff).await;
            assert_sdk_timeout_reply(&mut reply).await;
            events
                .send(ScriptEvent::Finished(Ok(None)))
                .expect("finish the still-active run");
            released_early
        };
        let (outcome, released_early) = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(
                runner.run_with(inputs, |_| Ok(ScriptRun::external(receiver))),
                host
            )
        })
        .await
        .expect("the timeout and SDK cutoff settle");

        assert!(outcome.ok, "{outcome:?}");
        assert_call_timeout_events(&sink.events);
        assert_callback_agent_terminals(&sink.events);
        assert!(
            !released_early,
            "the accepted ticket must stay live while the root terminal write is held"
        );
    }

    async fn assert_sdk_timeout_reply(
        reply: &mut tokio::sync::mpsc::UnboundedReceiver<ExternalReply>,
    ) {
        let answer = reply
            .recv()
            .await
            .expect("the SDK receives the call result");
        assert_eq!(answer.id, fixture_id(1));
        assert!(!answer.ok);
        assert_eq!(answer.value["kind"], "timed_out");
        assert_eq!(answer.value["limit_secs"], 1);
    }

    fn assert_call_timeout_events(sink: &InMemorySink) {
        let events = sink.snapshot();
        let order: Vec<_> = events
            .iter()
            .filter_map(|entry| match &entry.event {
                Event::NodeTimedOut {
                    run_id,
                    node_id,
                    limit_secs,
                    ..
                } => {
                    assert_eq!((run_id.as_str(), node_id.as_str()), ("run_test", "lens#1"));
                    assert_eq!(*limit_secs, 1);
                    Some("timeout")
                },
                Event::NodeFinished {
                    node_id, failure, ..
                } if node_id == "lens#1" => {
                    assert!(
                        matches!(
                            failure,
                            Some(NodeFailure::TimedOut {
                                limit_secs: 1,
                                stderr_tail: None
                            })
                        ),
                        "expected a typed per-call timeout: {failure:?}"
                    );
                    Some("node")
                },
                _ => None,
            })
            .collect();
        assert_eq!(order, ["timeout", "node"]);
    }

    #[derive(Default)]
    struct PostSealTerminalSink {
        events: InMemorySink,
        cancel: std::sync::OnceLock<CancelSignal>,
    }

    #[async_trait]
    impl EventSink for PostSealTerminalSink {
        async fn record(&self, event: Event) {
            if matches!(&event, Event::SubagentFailed { parent_node_id, .. } if parent_node_id == "lens#1")
            {
                assert!(
                    self.cancel.get().is_some_and(CancelSignal::is_cancelled),
                    "ticketless failures must publish during runner teardown"
                );
            }
            self.events.record(event).await;
        }
    }

    struct ObservePostSealRefusal {
        inner: Arc<LoopAgent>,
        drained: Arc<Notify>,
        sink: Arc<PostSealTerminalSink>,
    }

    #[async_trait]
    impl Agent for ObservePostSealRefusal {
        async fn run(&self, run_id: &str, node_id: &str, req: AgentRequest) -> AgentRun {
            self.sink
                .cancel
                .set(AgentPublications::runner_cancel().expect("runner owns cancellation"))
                .expect("runner cancellation is captured once");
            let run = self.inner.run(run_id, node_id, req).await;
            assert!(
                matches!(
                    &run.result,
                    Err(AgentError::Tool {
                        source: ToolError::Invocation { source, .. },
                        ..
                    }) if crate::tool::CutOffCause::of(source.as_ref()).is_some()
                ),
                "expected a dispatch cutoff refusal at the root: {:?}",
                run.result
            );
            self.drained.notify_one();
            run
        }
    }

    async fn assert_cutoff_has_no_ticket(cutoff: crate::tool::DispatchCutoff) {
        let mut release = pin!(cutoff.release());
        let released = tokio::task::unconstrained(poll_fn(|cx| {
            Poll::Ready(release.as_mut().poll(cx).is_ready())
        }))
        .await;
        assert!(released, "the post-seal refusal cannot enroll a ticket");
    }

    #[tokio::test(start_paused = true)]
    async fn repair4_post_seal_callback_drain_pairs_descendants_during_teardown() {
        let (hub, mut callbacks) = CallbackHub::new();
        let sink = Arc::new(PostSealTerminalSink::default());
        let drained = Arc::new(Notify::new());
        let (runner, inputs) = sdk_callback_runner(sink.clone(), hub.clone(), |inner| {
            Arc::new(ObservePostSealRefusal {
                inner,
                drained: drained.clone(),
                sink: sink.clone(),
            })
        });
        let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
        let (replies, mut reply) = tokio::sync::mpsc::unbounded_channel();
        events
            .send(ScriptEvent::Call(sdk_lens_call(1, 1, &replies)))
            .expect("queue the call");
        let host = async {
            let call = callbacks.recv().await.expect("the leaf queues a callback");
            assert_eq!(call.agent_node_id, "lens#1");
            hub.mark_sent(call.id);
            let cutoff = hub.close_dispatch();
            cutoff.seal_admission();
            assert!(hub.is_pending(call.id), "sent callbacks await the drain");
            assert_eq!(
                failed_descendant_lifecycle(&sink.events.snapshot(), "run_test", "lens#1"),
                [("start", "middle", 1), ("start", "leaf", 2)],
            );
            hub.finish_dispatch();
            // Check release while the callback's response still holds the refusal.
            assert_cutoff_has_no_ticket(cutoff).await;
            drained.notified().await;
            assert!(!hub.is_pending(call.id));
            // Keep the driver active while any ordinary reply could settle.
            assert!(
                tokio::time::timeout(Duration::from_secs(1), reply.recv())
                    .await
                    .is_err(),
                "the sealed callback must not reply while the driver is active"
            );
            assert!(
                sink.cancel
                    .get()
                    .is_some_and(|signal| !signal.is_cancelled()),
                "the reply observation must finish before teardown"
            );
            events
                .send(ScriptEvent::Finished(Ok(None)))
                .expect("tear down the run");
        };
        let (outcome, ()) = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(
                runner.run_with(inputs, |_| Ok(ScriptRun::external(receiver))),
                host
            )
        })
        .await
        .expect("the drained callback and run settle");

        assert!(outcome.ok, "{outcome:?}");
        assert!(
            reply.try_recv().is_err(),
            "the sealed callback must not produce an ordinary SDK reply"
        );
        assert_callback_agent_terminals(&sink.events);
    }
    // End U11 repair 4 callback drain regressions
    // End nested callback lifecycle tests
}
// END U11 nested callback cutoff pairing
// End U11 grouped repair 1 test region

// U20 Rust host boundary tests begin
#[derive(Default)]
struct U20ShellProbe {
    calls: Mutex<Vec<crate::node::ShellNodeRequest>>,
}

#[async_trait::async_trait]
impl NodeExecutor for U20ShellProbe {
    async fn execute(
        &self,
        _: &str,
        _: &str,
        request: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        panic!("unexpected dispatch: {request:?}");
    }

    async fn run_shell(
        &self,
        _: &str,
        _: &str,
        request: crate::node::ShellNodeRequest,
    ) -> Result<crate::node::ShellOutput, NodeError> {
        self.calls.lock().expect("probe requests").push(request);
        Ok(crate::node::ShellOutput {
            stdout: "probe executed".into(),
            stderr: String::new(),
            exit_code: Some(0),
            signal: None,
            timed_out: false,
        })
    }
}

fn u20_shell_plan() -> Value {
    let mut plan = spec_json(&budget(1, 10));
    plan["commands"]["echo"]["env"] = json!({"ORNO_TEST_PAYLOAD":"configured"});
    plan["commands"]["echo"]["timeout_secs"] = json!(4);
    plan
}

async fn u20_external_reply(
    request: CallRequest,
    transport: Arc<FakeTransport>,
    setup: TapeSetup,
) -> ExternalReply {
    let fixture = script(&u20_shell_plan(), "return null;");
    let (run, inputs) = TestRun::new(&fixture, transport, RunnerConfig::default(), setup).await;
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    let (reply_to, mut replies) = tokio::sync::mpsc::unbounded_channel();
    let id = serde_json::from_value(json!(7)).expect("nonzero external ID");
    let call = HostCall::external(id, request, reply_to).expect("external call");
    events.send(ScriptEvent::Call(call)).expect("submit call");
    let executing = run
        .runner
        .run_with(inputs, |_| Ok(ScriptRun::external(incoming)));
    tokio::pin!(executing);
    tokio::time::timeout(Duration::from_secs(5), async {
        let reply = tokio::select! {
            outcome = &mut executing => panic!("runner exited before reply: {outcome:?}"),
            reply = replies.recv() => reply.expect("external reply"),
        };
        events
            .send(ScriptEvent::Finished(Ok(None)))
            .expect("finish callback");
        assert!(executing.await.ok);
        reply
    })
    .await
    .expect("callback settles")
}

fn u20_external_request(kind: HostKind, name: &str, payload: Value) -> CallRequest {
    CallRequest {
        kind,
        name: name.into(),
        seq: 1,
        payload,
        metadata: CallMetadata::default(),
    }
}

#[rstest::rstest]
#[case::non_object(json!([]), "payload")]
#[case::env_wrong_kind(json!({"env": []}), "env")]
#[case::env_value_wrong_kind(json!({"env": {"ORNO_TEST_PAYLOAD": 5}}), "env")]
#[case::env_key_empty(json!({"env": {"": "fixture"}}), "env")]
#[case::env_key_equals(json!({"env": {"ORNO=FIXTURE": "fixture"}}), "env")]
#[case::env_key_nul(json!({"env": {"ORNO\0FIXTURE": "fixture"}}), "env")]
#[case::stdin_wrong_kind(json!({"stdin": 5}), "stdin")]
#[case::args_wrong_kind(json!({"args": "argument"}), "args")]
#[case::args_element_wrong_kind(json!({"args": ["argument", 5]}), "args")]
#[tokio::test]
async fn u20_external_shell_rejects_malformed_payload_before_dispatch(
    #[case] payload: Value,
    #[case] option: &str,
) {
    let probe = Arc::new(U20ShellProbe::default());
    let reply = u20_external_reply(
        u20_external_request(HostKind::Cmd, "echo", payload),
        FakeTransport::echo(),
        TapeSetup {
            shell_executor: Some(probe.clone()),
            ..TapeSetup::default()
        },
    )
    .await;
    assert!(
        probe.calls.lock().expect("probe requests").is_empty(),
        "{option} reached the shell"
    );
    assert!(!reply.ok, "{reply:?}");
    assert_eq!(reply.value["kind"], "executor_error");
    assert!(reply.value.to_string().contains(option), "{reply:?}");
}

#[rstest::rstest]
#[case::omitted(json!({}), "configured", 4, None)]
#[case::null(json!({"env":null, "args":null, "stdin":null}), "configured", 4, None)]
#[case::override_values(json!({"env":{"ORNO_TEST_PAYLOAD":"override"}, "args":["arg"], "stdin":"in", "timeout_secs":2}), "override", 2, Some("in"))]
#[tokio::test]
async fn u20_external_shell_passes_default_or_explicit_options_to_the_executor(
    #[case] payload: Value,
    #[case] env: &str,
    #[case] timeout: u64,
    #[case] stdin: Option<&str>,
) {
    let probe = Arc::new(U20ShellProbe::default());
    let reply = u20_external_reply(
        u20_external_request(HostKind::Cmd, "echo", payload),
        FakeTransport::echo(),
        TapeSetup {
            shell_executor: Some(probe.clone()),
            ..TapeSetup::default()
        },
    )
    .await;
    assert!(reply.ok, "{reply:?}");
    let calls = probe.calls.lock().expect("probe requests");
    let [request] = calls.as_slice() else {
        panic!("expected one executor call, got {}", calls.len());
    };
    assert_eq!(request.env["ORNO_TEST_PAYLOAD"], env);
    assert_eq!(request.timeout, Some(Duration::from_secs(timeout)));
    assert_eq!(request.stdin.as_deref(), stdin);
    assert_eq!(
        request.args,
        if stdin.is_some() {
            &["arg"][..]
        } else {
            &[][..]
        }
    );
}

#[rstest::rstest]
#[case::zero(json!(0))]
#[case::negative(json!(-1))]
#[case::fractional(json!(0.5))]
#[case::out_of_range(json!(18_446_744_073_709_551_616.0_f64))]
#[case::string(json!("2"))]
#[case::null(json!(null))]
#[tokio::test]
async fn u20_external_run_rejects_invalid_timeout_before_dispatch(#[case] timeout: Value) {
    let transport = FakeTransport::echo();
    let probe = Arc::new(U20ShellProbe::default());
    for (kind, name) in [(HostKind::Agent, "lens"), (HostKind::Cmd, "echo")] {
        let reply = u20_external_reply(
            u20_external_request(
                kind,
                name,
                json!({"prompt":"fixture", "timeout_secs":timeout}),
            ),
            transport.clone(),
            TapeSetup {
                shell_executor: Some(probe.clone()),
                ..TapeSetup::default()
            },
        )
        .await;
        assert!(!reply.ok, "{kind:?} accepted {timeout}: {reply:?}");
        assert_eq!(reply.value["kind"], "executor_error");
        assert!(
            reply.value.to_string().contains("timeout_secs"),
            "{reply:?}"
        );
    }
    assert!(transport.prompts().is_empty());
    assert!(probe.calls.lock().expect("probe requests").is_empty());
}

#[rstest::rstest]
#[case::zero("0")]
#[case::negative("-1")]
#[case::fractional("0.5")]
#[case::out_of_range("2 ** 64")]
#[case::string("'2'")]
#[case::null("null")]
#[tokio::test]
async fn u20_js_run_rejects_invalid_timeouts_on_both_call_kinds(#[case] value: &str) {
    let fixture = script(&u20_shell_plan(), &format!(
        "const options = {{timeout_secs: {value}}};
         const results = await Promise.allSettled([Promise.resolve().then(() => ctx.agent.lens('fixture', options)), Promise.resolve().then(() => ctx.cmd.echo([], options))]);
         return results.map(result => result.status === 'rejected' ? result.reason.message : 'accepted');"
    ));
    let transport = FakeTransport::echo();
    let probe = Arc::new(U20ShellProbe::default());
    let result = run_script_with(
        &fixture,
        transport.clone(),
        2,
        TapeSetup {
            shell_executor: Some(probe.clone()),
            ..TapeSetup::default()
        },
    )
    .await;
    assert!(result.outcome.ok, "{:?}", result.outcome);
    let output = result.outcome.output.expect("script results");
    let replies = output.as_array().expect("per-call outcomes");
    assert_eq!(replies.len(), 2);
    for reply in replies {
        assert!(
            reply
                .as_str()
                .is_some_and(|value| value.contains("timeout_secs")),
            "{output}"
        );
    }
    assert!(transport.prompts().is_empty());
    assert!(probe.calls.lock().expect("probe requests").is_empty());
}
// U20 Rust host boundary tests end
