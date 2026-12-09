use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tempfile::TempDir;

use super::*;
use crate::agent::loop_agent::{LoopAgent, LoopAgentConfig};
use crate::error::{LlmError, NodeError};
use crate::events::InMemorySink;
use crate::llm::{LlmRequest, LlmResponse, LlmTransport, Usage};
use crate::node::agent::AgentExecutor;
use crate::node::shell::ShellExecutor;
use crate::node::{NodeExecutor, NodeRequest, NodeResponse};
use crate::script::ScriptLimits;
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
        reported_usage: None,
        usage: Some(Usage {
            prompt_tokens: 10,
            completion_tokens: 5,
            total_tokens: 15,
            cache_read_tokens: None,
        }),
        tool_calls: Vec::new(),
        reasoning: Vec::new(),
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
    pub(super) bwrap: Option<Arc<crate::sandbox::Bwrap>>,
    pub(super) agent_executor: Option<Arc<dyn NodeExecutor>>,
    pub(super) shell_executor: Option<Arc<dyn NodeExecutor>>,
    /// Registers a worktree executor over this repository.
    pub(super) repo: Option<std::path::PathBuf>,
    /// Gives agents the builtin tools; without it they can only converse.
    pub(super) builtin_tools: bool,
    /// Starts the run's wall clock earlier than the run itself.
    pub(super) started_at: Option<Instant>,
}

fn test_recorder(path: &std::path::Path, inner: Arc<InMemorySink>) -> Arc<TapeRecorder> {
    let header = TapeHeader {
        format_version: TAPE_FORMAT_VERSION,
        script: ScriptRef {
            path: "pipeline.js".to_string(),
            blake3: "0".repeat(64),
        },
        run_id: "run_test".to_string(),
        clock_ms: 1_700_000_000_000.0,
        env: BTreeMap::new(),
        policy_digest: None,
    };
    TapeRecorder::create(path, header, inner).expect("recording is created")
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
        let worktrees = Arc::new(crate::node::worktree::WorktreeExecutor::new(
            repo,
            Arc::clone(sink),
        ));
        registry.register("worktree", worktrees.clone());
        if let Some(git) = &spec.git {
            let merge = crate::node::merge::MergeExecutor::new(crate::node::merge::MergeDeps {
                worktrees,
                shell,
                sink: Arc::clone(sink),
                redactor: Arc::new(Redactor::default()),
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
    let middleware: BTreeMap<_, _> = spec
        .agents
        .iter()
        .map(|(name, config)| {
            let resolved = spec.middleware.resolve(Some(&config.middleware));
            (name.clone(), Arc::new(resolved))
        })
        .collect();
    let agent = Arc::new_cyclic(|parent| {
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
            spill: None,
            tools,
        })
    });
    AgentExecutor::from_agent(agent).with_middleware(middleware)
}

pub(super) async fn run_script_with(
    script: &Script,
    transport: Arc<FakeTransport>,
    max_parallel: usize,
    setup: TapeSetup,
) -> Finished {
    let memory = Arc::new(InMemorySink::new());
    let recorder = setup
        .record_to
        .as_deref()
        .map(|path| test_recorder(path, memory.clone()));
    let sink: Arc<dyn EventSink> = match &recorder {
        Some(recorder) => recorder.clone(),
        None => memory.clone(),
    };
    let registry = test_registry(transport, &sink, &setup, &script.spec);
    let config = RunnerConfig {
        max_parallel_calls: max_parallel,
        ..RunnerConfig::default()
    };
    let redactor = setup.redactor.unwrap_or_default();
    let runner = ScriptRunner::new(sink, Arc::new(registry), redactor, config);
    let outcome = runner
        .run(
            &script.vm,
            ScriptRunInputs {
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
            },
        )
        .await;
    if let Some(recorder) = &recorder {
        recorder.finish().expect("recording is written");
    }
    let events = normalized(&memory, script);
    Finished { outcome, events }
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
    insta::assert_yaml_snapshot!(done.events);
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
    insta::assert_yaml_snapshot!(done.events);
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
    insta::assert_yaml_snapshot!(done.events);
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
    insta::assert_yaml_snapshot!(done.events);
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
        Ok(LlmResponse {
            finish_reason: Some("tool_calls".to_string()),
            tool_calls: vec![crate::llm::OrnoChatToolCall {
                call_id: "c1".into(),
                fn_name: "Nope".into(),
                fn_arguments: json!({}),
            }],
            ..text_reply("")
        })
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
    insta::assert_yaml_snapshot!(done.events);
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
    insta::assert_yaml_snapshot!(done.events);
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
    insta::assert_yaml_snapshot!(done.events);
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
    insta::assert_yaml_snapshot!(done.events);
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
    expected_hash: &str,
) -> (Value, Vec<String>) {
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
    assert_eq!(entry["request_hash"], expected_hash);
    (
        recorded.outcome.output.expect("recorded run output"),
        transport.prompts(),
    )
}

#[tokio::test]
async fn unedited_agent_input_keeps_legacy_fence_bytes_and_request_hash() {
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
        let (recorded_output, legacy_prompts) =
            record_agent_input_fixture(&legacy, &recording, expected_hash).await;
        let legacy_prompt = recorded_output["prompt"]
            .as_str()
            .expect("original JS prompt");
        assert_eq!(legacy_prompts, [legacy_prompt]);

        let structured_tape = structured.dir.path().join("structured.ndjson");
        let (_, structured_prompts) =
            record_agent_input_fixture(&structured, &structured_tape, expected_hash).await;
        assert_eq!(structured_prompts, [legacy_prompt]);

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
        assert!(replayed.outcome.ok, "{:?}", replayed.outcome);
        assert_eq!(
            replayed.outcome.output.as_ref(),
            Some(&recorded_output["text"])
        );
        assert!(offline.prompts().is_empty());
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
