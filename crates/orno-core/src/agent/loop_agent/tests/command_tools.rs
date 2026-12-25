//! Commands offered to agents as `cmd.<name>` tools: the handler on its own,
//! then through the agent loop with its effect gate and parse-error path.

mod agent_loop;
#[cfg(unix)]
mod bash;
mod handler;
#[cfg(unix)]
mod sandbox;
mod workspace;
#[cfg(unix)]
mod workspace_links;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rstest::rstest;
use serde_json::{Value, json};
use tempfile::TempDir;

use super::subagent::child_agent_config;
use crate::agent::loop_agent::{LoopAgent, LoopAgentConfig};
use crate::agent::{Agent, AgentRequest};
use crate::error::{AgentError, RecoverableKind, ToolError};
use crate::events::{Event, InMemorySink, Redactor, ToolDenialCode};
use crate::execution::RunnerConfig;
use crate::llm::OrnoChatMessage;
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{
    BlockReason, Disposition, PiiSettings, PrivacyAction, Recognizer,
};
use crate::node::ShellExecutor;
use crate::pipeline::{AgentConfig, AgentPolicy, CommandSpec, Root};
#[cfg(all(feature = "sandbox", target_os = "linux"))]
use crate::sandbox::Bwrap;
#[cfg(all(unix, feature = "sandbox"))]
use crate::sandbox::SandboxBackend;
#[cfg(all(feature = "sandbox", target_os = "linux"))]
use crate::sandbox::probe_test::with_action;
#[cfg(unix)]
use crate::sandbox::probe_test::{Probe, with_heartbeat};
use crate::test_support::agent::{
    RecordingScriptedTransport, agent_with_tools, policy, request, text_response,
    tool_calls_response,
};
#[cfg(unix)]
use crate::tool::{BashHandler, SubagentHandler};
use crate::tool::{
    CommandToolHandler, ToolEffect, ToolHandler, ToolInvocation, command_tool_handlers,
};

fn spec(value: Value) -> CommandSpec {
    serde_json::from_value(value).expect("test CommandSpec must deserialize")
}

fn handler_with(name: &str, value: Value, shell: ShellExecutor) -> CommandToolHandler {
    CommandToolHandler::new(name, &spec(value), shell)
        .expect("a literal-env command builds")
        .expect("the command declares a tool block")
}

fn handler(name: &str, value: Value) -> CommandToolHandler {
    handler_with(name, value, ShellExecutor::default())
}

fn tool_block(effect: &str, allow_args: bool) -> Value {
    json!({ "description": "test command", "effect": effect, "allow_args": allow_args })
}

/// ctx.cmd's stderr tail, which `cmd.*` tools share by default.
fn default_tail() -> usize {
    RunnerConfig::default().max_output_bytes
}

fn commands_of(entries: &[(&str, Value)]) -> BTreeMap<String, CommandSpec> {
    entries
        .iter()
        .map(|(name, value)| ((*name).to_string(), spec(value.clone())))
        .collect()
}

/// The process cwd, which a sandboxed child starts in and so must be mounted.
#[cfg(unix)]
fn here() -> PathBuf {
    std::env::current_dir()
        .and_then(|dir| dir.canonicalize())
        .expect("current dir")
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
fn bwrap() -> Arc<dyn SandboxBackend> {
    Arc::new(Bwrap::locate().expect("bubblewrap is required to run the sandbox tests"))
}

fn tmp() -> TempDir {
    TempDir::new().expect("tempdir")
}

fn expect_recoverable(result: Result<String, ToolError>) -> (RecoverableKind, String) {
    match result {
        Err(ToolError::Recoverable {
            name,
            kind,
            message,
        }) => {
            assert!(
                name.starts_with("cmd."),
                "recoverable error names the tool: {name}"
            );
            (kind, message)
        },
        other => panic!("expected a recoverable tool error, got {other:?}"),
    }
}

fn assert_read_only_root_denial(result: &Result<String, ToolError>) {
    assert!(
        matches!(
            result,
            Err(ToolError::Denied {
                code: ToolDenialCode::ReadOnlyRoot,
                ..
            })
        ),
        "expected a read_only_root denial, got {result:?}",
    );
}

/// A loop agent offered the one command `name` as `cmd.<name>`, plus the sink it emits to.
fn agent_with_command(
    name: &str,
    command: Value,
    shell: &ShellExecutor,
    transport: Arc<RecordingScriptedTransport>,
) -> (LoopAgent, Arc<InMemorySink>) {
    let tools = command_tool_handlers(&commands_of(&[(name, command)]), shell, default_tail())
        .expect("literal commands build");
    let sink = Arc::new(InMemorySink::new());
    (agent_with_tools(transport, sink.clone(), tools), sink)
}

/// A canonical temp dir standing in for a worktree the call is bound to.
fn worktree() -> (TempDir, PathBuf) {
    let dir = tmp();
    let path = dir.path().canonicalize().expect("canonical worktree");
    (dir, path)
}

fn bound_to(dir: &Path) -> ToolInvocation<'_> {
    ToolInvocation {
        workspace: Some(dir),
        ..ToolInvocation::for_test("c1")
    }
}

/// Room for one tool call and the final answer, with only `tool` allowed.
fn loop_request(tool: &str) -> AgentRequest {
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 2;
    req.allowed_tools = vec![tool.into()];
    req
}

fn last_tool_result(transport: &RecordingScriptedTransport, request_index: usize) -> String {
    transport.messages_seen()[request_index]
        .iter()
        .rev()
        .find_map(|m| match m {
            OrnoChatMessage::ToolResult { content, .. } => Some(content.clone()),
            _ => None,
        })
        .expect("request carries a tool result")
}

/// A child agent allowed `tool`, with room for one call and its answer.
fn child_calling(tool: &str) -> AgentConfig {
    AgentConfig {
        allowed_tools: vec![tool.into()],
        policy: AgentPolicy {
            max_iterations: 3,
            max_tool_calls: 2,
            ..policy()
        },
        ..child_agent_config()
    }
}
