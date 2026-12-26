mod agent_input;
mod calls;
mod external_calls;
mod history;
mod nested_cutoff;
mod run_end;
mod shell;
mod tool_denials;
mod transcript;
mod transcript_privacy;
mod usage;

use std::num::NonZeroU64;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use tempfile::TempDir;

use super::*;
use crate::agent::loop_agent::{LoopAgent, LoopAgentConfig};
use crate::error::{AgentError, LlmError, NodeError};
use crate::events::{GitEventSink, InMemorySink};
use crate::llm::{LlmRequest, LlmResponse, LlmTransport, Usage};
use crate::middleware::ResolvedMiddleware;
use crate::node::{
    AgentExecutor, MergeDeps, MergeExecutor, NodeExecutor, NodeRequest, NodeResponse,
    ShellExecutor, WorktreeExecutor,
};
use crate::script::{
    CallRequest, ExternalReply, ExternalSettlement, HostKind, ScriptEvent, ScriptLimits, ScriptRun,
    ScriptVm,
};
use crate::test_support::agent::HighEffortTransport;
use crate::test_support::sink::HoldingSink;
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

const SECRET: &str = "hunter2-hunter2";
const EMAIL: &str = "a@b.com";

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

fn spec_with_field_rule(pointer: &str) -> Value {
    let mut spec = spec_json(&budget(4, 30));
    spec["agents"]["lens"]["middleware"]["pii"]["fields"] =
        json!([{ "id": "ids", "pointer": pointer, "action": "redact" }]);
    spec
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

fn regex_pii(pattern: &str) -> Value {
    json!({ "recognizers": [
        { "kind": "regex", "id": "tag", "action": "redact", "pattern": pattern }
    ] })
}
