//! The public sandbox backend API, through normal agent and shell dispatch.
#![cfg(unix)]

use std::path::Path;
#[cfg(feature = "sandbox")]
use std::path::PathBuf;
use std::sync::Arc;
#[cfg(feature = "sandbox")]
use std::sync::mpsc;
#[cfg(feature = "sandbox")]
use std::thread::{self, ThreadId};
#[cfg(feature = "sandbox")]
use std::time::Duration;

use orno_core::SandboxError;
use orno_core::agent::loop_agent::{LoopAgent, LoopAgentConfig};
use orno_core::agent::{Agent, AgentRequest, AgentRun};
use orno_core::events::{InMemorySink, Redactor, ToolDenialCode};
use orno_core::llm::{LlmResponse, OrnoChatMessage, OrnoChatToolCall, ScriptedTransport, Usage};
#[cfg(feature = "sandbox")]
use orno_core::node::NodeRequest;
use orno_core::node::{
    AgentExecutor, DEFAULT_MAX_NODE_OUTPUT_BYTES, MergeDeps, MergeExecutor, ShellExecutor,
    ShellNodeRequest, ShellOutput, WorktreeExecutor,
};
use orno_core::sandbox::{Bwrap, SandboxBackend, SandboxSite, SandboxSpec, prepare};
use orno_core::tool::{ToolHandler, builtin_handlers};
use serde_json::json;
#[cfg(feature = "sandbox")]
use tokio::process::Command;

#[test]
fn public_node_facade_exposes_executors_and_typed_shell() {
    type ShellFields = (String, String, Option<i64>, Option<i32>, bool);

    fn assert_executor<T: orno_core::node::NodeExecutor>() {}
    fn typed_output(_: &impl Future<Output = Result<ShellOutput, orno_core::error::NodeError>>) {}

    assert_executor::<AgentExecutor>();
    assert_executor::<WorktreeExecutor>();
    assert_executor::<MergeExecutor>();
    assert_executor::<ShellExecutor>();
    let _: fn(MergeDeps) -> Result<MergeExecutor, orno_core::PipelineError> = MergeExecutor::new;
    let _: usize = DEFAULT_MAX_NODE_OUTPUT_BYTES;

    let request = ShellNodeRequest {
        command: "true".into(),
        args: Vec::new(),
        stdin: None,
        env: Default::default(),
        timeout: None,
        sandbox: None,
        cwd: None,
    };
    typed_output(&ShellExecutor::default().run_shell("run_test", "shell#1", request));

    let _: fn(ShellOutput) -> ShellFields = |output| {
        (
            output.stdout,
            output.stderr,
            output.exit_code,
            output.signal,
            output.timed_out,
        )
    };
}

fn sandbox(root: &Path) -> SandboxSpec {
    SandboxSpec {
        ro: vec![root.to_path_buf()],
        rw: vec![],
        network: false,
    }
}

async fn bash(backend: Option<Arc<dyn SandboxBackend>>, sandbox: Option<SandboxSpec>) -> AgentRun {
    let redactor = Arc::new(Redactor::default());
    let tools = builtin_handlers(&redactor, 2048, backend);
    let usage = || {
        Some(Usage {
            input_tokens: 10,
            output_tokens: 5,
            total_tokens: 15,
            ..Default::default()
        })
    };
    let transport = Arc::new(ScriptedTransport::new(vec![
        LlmResponse {
            finish_reason: Some("tool_calls".to_string()),
            usage: usage(),
            ..LlmResponse::tool_calls(vec![OrnoChatToolCall {
                call_id: "first".into(),
                fn_name: "Bash".into(),
                fn_arguments: json!({ "command": "echo real-shell" }),
            }])
        },
        LlmResponse {
            finish_reason: Some("stop".to_string()),
            usage: usage(),
            ..LlmResponse::text("done")
        },
    ]));
    let agent = LoopAgent::new(LoopAgentConfig {
        transport,
        sink: Arc::new(InMemorySink::new()),
        redactor,
        body_excerpt_max_bytes: 2048,
        tools,
    });
    let mut request: AgentRequest = serde_json::from_value(json!({
        "agent_name": "embedder",
        "initial_prompt": "run a shell probe",
        "provider": "openai",
        "model": "scripted",
        "policy": {
            "max_iterations": 3,
            "max_total_tokens": 1000,
            "max_tool_calls": 1,
            "max_subagent_depth": 0,
            "max_parse_retries": 0,
            "allow_mutations": true,
            "allow_network": true,
            "unconfined_shell": sandbox.is_none(),
            "roots": sandbox.as_ref().map_or_else(Vec::new, |spec| spec.ro.clone()),
        },
        "allowed_tools": ["Bash"],
    }))
    .expect("agent request");
    request.policy.sandbox = sandbox;
    agent.run("run_test", "agent#1", request).await
}

fn bash_result(call: &AgentRun) -> &str {
    assert!(call.result.is_ok(), "{:?}", call.result);
    call.transcript
        .iter()
        .find_map(|message| match message {
            OrnoChatMessage::ToolResult { content, .. } => Some(content.as_str()),
            _ => None,
        })
        .expect("Bash result reached the agent transcript")
}

#[tokio::test]
async fn a_typed_none_allows_unconfined_bash_and_refuses_sandboxed_bash() {
    let backend: Option<Arc<dyn SandboxBackend>> = None;
    let unconfined = bash(backend.clone(), None).await;
    assert!(bash_result(&unconfined).contains("real-shell"));

    let dir = tempfile::tempdir().expect("tempdir");
    let jailed = bash(backend, Some(sandbox(dir.path()))).await;
    assert!(
        matches!(
            jailed.result,
            Err(orno_core::AgentError::Tool {
                source: orno_core::ToolError::Denied {
                    code: ToolDenialCode::SandboxUnavailable,
                    ..
                },
                ..
            })
        ),
        "{:?}",
        jailed.result,
    );
}

#[derive(Debug)]
#[cfg(feature = "sandbox")]
struct TestBackend {
    cwd: PathBuf,
    runtime: ThreadId,
    heartbeat: std::sync::Mutex<Vec<Heartbeat>>,
}

#[derive(Debug)]
#[cfg(feature = "sandbox")]
struct Heartbeat {
    entered: tokio::sync::oneshot::Sender<()>,
    acknowledge: mpsc::Receiver<()>,
}

#[cfg(feature = "sandbox")]
fn heartbeat() -> (Heartbeat, impl Future<Output = ()>) {
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (beat, acknowledge) = mpsc::channel();
    let tick = async move {
        waiting.await.expect("backend started wrapping");
        beat.send(()).expect("backend is still wrapping");
    };
    (
        Heartbeat {
            entered,
            acknowledge,
        },
        tick,
    )
}

#[cfg(feature = "sandbox")]
async fn with_heartbeat<T>(run: impl Future<Output = T>, tick: impl Future<Output = ()>) -> T {
    let (result, ()) =
        tokio::time::timeout(Duration::from_secs(8), async { tokio::join!(run, tick) })
            .await
            .expect("backend dispatch or its heartbeat timed out");
    result
}

#[cfg(feature = "sandbox")]
impl SandboxBackend for TestBackend {
    fn wrap(
        &self,
        sandbox: &SandboxSpec,
        cwd: &Path,
        program: &str,
        args: &[String],
    ) -> Result<Command, SandboxError> {
        assert_eq!(cwd, self.cwd);
        assert_eq!(sandbox.ro, [cwd]);
        assert!(sandbox.rw.is_empty());
        assert_ne!(
            thread::current().id(),
            self.runtime,
            "wrapping blocked the async thread"
        );
        let heartbeat = self
            .heartbeat
            .lock()
            .expect("test backend")
            .pop()
            .expect("one heartbeat per wrap");
        heartbeat.entered.send(()).expect("heartbeat task");
        heartbeat
            .acknowledge
            .recv_timeout(Duration::from_secs(5))
            .expect("the runtime must advance during backend wrapping");
        assert_eq!(program, "/bin/sh");
        assert_eq!(args, ["-c", "echo real-shell"]);
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "echo injected-backend"]);
        Ok(command)
    }
}

#[cfg(feature = "sandbox")]
#[tokio::test(flavor = "current_thread")]
async fn prepare_accepts_an_injected_backend_used_by_bash_and_shell() {
    use orno_core::node::NodeExecutor;

    let dir = tempfile::tempdir().expect("tempdir");
    let base = dir.path().canonicalize().expect("tempdir path");
    let mut spec = sandbox(Path::new("."));
    let (bash_heartbeat, bash_tick) = heartbeat();
    let (shell_heartbeat, shell_tick) = heartbeat();
    let backend = prepare(
        [SandboxSite {
            spec: &mut spec,
            roots: None,
        }],
        &base,
        || {
            Ok(TestBackend {
                cwd: base.clone(),
                runtime: thread::current().id(),
                heartbeat: std::sync::Mutex::new(vec![shell_heartbeat, bash_heartbeat]),
            })
        },
    )
    .expect("prepare accepts an embedder backend");
    let agent = with_heartbeat(bash(backend.clone(), Some(spec.clone())), bash_tick).await;
    assert!(bash_result(&agent).contains("injected-backend"));
    assert!(!bash_result(&agent).contains("real-shell"));

    let shell = ShellExecutor::default().with_sandbox(backend);
    let request = NodeRequest::Shell(ShellNodeRequest {
        command: "/bin/sh".into(),
        args: vec!["-c".into(), "echo real-shell".into()],
        stdin: None,
        env: Default::default(),
        timeout: None,
        sandbox: Some(spec),
        cwd: Some(base),
    });
    let result = with_heartbeat(shell.execute("run_test", "shell#1", request), shell_tick)
        .await
        .expect("command ran");
    assert_eq!(result.output["exit_code"], 0);
    assert_eq!(result.output["stdout"], "injected-backend\n");
}

fn prepared_guide_handlers(
    base: &Path,
    spec: &mut SandboxSpec,
    redactor: &Arc<Redactor>,
) -> Result<Vec<Arc<dyn ToolHandler>>, SandboxError> {
    let site = SandboxSite { spec, roots: None };
    let backend = prepare([site], base, Bwrap::locate)?;
    Ok(builtin_handlers(redactor, 2048, backend))
}

#[test]
fn embedding_guide_patterns_compile_without_a_host_bwrap_requirement() {
    let dir = tempfile::tempdir().expect("tempdir");
    let base = dir.path();
    let redactor = Arc::new(Redactor::default());
    let mut spec = sandbox(Path::new("."));
    match prepared_guide_handlers(base, &mut spec, &redactor) {
        Ok(handlers) => assert!(handlers.iter().any(|handler| handler.name() == "Bash")),
        Err(
            SandboxError::BwrapNotFound { .. }
            | SandboxError::UnsupportedPlatform { .. }
            | SandboxError::FeatureDisabled,
        ) => {},
        Err(error) => panic!("unexpected prepare error: {error}"),
    }

    let backend = Bwrap::locate()
        .ok()
        .map(|backend| Arc::new(backend) as Arc<dyn SandboxBackend>);
    let handlers = builtin_handlers(&redactor, 2048, backend);
    assert!(handlers.iter().any(|handler| handler.name() == "Bash"));
}
