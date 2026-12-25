//! Commands offered to agents as `cmd.<name>` tools: the handler on its own,
//! then through the agent loop with its effect gate and parse-error path.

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
use crate::sandbox::probe_test::with_action;
#[cfg(unix)]
use crate::sandbox::probe_test::{Probe, with_heartbeat};
use crate::sandbox::{Bwrap, SandboxBackend};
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
fn here() -> PathBuf {
    std::env::current_dir()
        .and_then(|dir| dir.canonicalize())
        .expect("current dir")
}

/// `None` (with a note on stderr) when bubblewrap is missing or cannot sandbox here, so the caller skips.
#[expect(
    clippy::print_stderr,
    reason = "a skipped sandbox test must say so in the test output"
)]
fn bwrap_or_skip(test: &str) -> Option<Arc<dyn SandboxBackend>> {
    let bwrap = match Bwrap::locate() {
        Ok(bwrap) => bwrap,
        Err(err) => {
            eprintln!("skipping {test}: bubblewrap unavailable ({err})");
            return None;
        },
    };
    // On PATH is not enough: hosts without unprivileged user namespaces refuse every sandbox.
    let probe = std::process::Command::new(bwrap.program())
        .args(["--unshare-all", "--ro-bind", "/", "/", "true"])
        .output();
    match probe {
        Ok(out) if out.status.success() => Some(Arc::new(bwrap)),
        Ok(out) => {
            let stderr = String::from_utf8_lossy(&out.stderr);
            eprintln!(
                "skipping {test}: bubblewrap cannot sandbox here ({})",
                stderr.trim()
            );
            None
        },
        Err(err) => {
            eprintln!("skipping {test}: bubblewrap does not start ({err})");
            None
        },
    }
}

fn tmp() -> TempDir {
    TempDir::new().expect("tempdir")
}

/// `vendor`, `vendor/x` and `src` under one canonical temp dir.
fn tree() -> (TempDir, PathBuf) {
    let dir = tmp();
    let base = dir.path().canonicalize().expect("canonical tempdir");
    for sub in ["vendor/x", "src"] {
        std::fs::create_dir_all(base.join(sub)).expect("mkdir");
    }
    (dir, base)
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

fn expect_invocation_error(result: Result<String, ToolError>, tool: &str) {
    match result {
        Err(ToolError::Invocation { name, .. }) => assert_eq!(name, tool),
        other => panic!("expected an invocation error, got {other:?}"),
    }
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

/// The directory a command printed as the first line of its stdout, canonicalized.
fn printed_dir(result: &str) -> PathBuf {
    let (_, stdout) = result
        .split_once("stdout:\n")
        .unwrap_or_else(|| panic!("no stdout section in {result:?}"));
    let line = stdout
        .lines()
        .next()
        .expect("the command printed a directory");
    Path::new(line)
        .canonicalize()
        .unwrap_or_else(|err| panic!("printed dir {line:?} does not resolve: {err}"))
}

/// Removes a file a wrong implementation may leave in orno's own cwd (the crate dir).
struct RemoveOnDrop(PathBuf);

impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        // Best effort: the file is absent whenever the code under test is right.
        std::fs::remove_file(&self.0).ok();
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

#[test]
fn handler_is_named_cmd_dot_command_and_describes_itself_from_the_tool_block() {
    let h = handler(
        "git_log",
        json!({
            "argv": ["git", "log"],
            "tool": { "description": "Show recent commits.", "effect": "mutations" },
        }),
    );

    assert_eq!(h.name(), "cmd.git_log");
    assert_eq!(h.description(), "Show recent commits.");
    assert!(!h.requires_jail());
}

#[rstest]
#[case::args_allowed(
    true,
    json!({
        "type": "object",
        "properties": { "args": { "type": "array", "items": { "type": "string" } } },
        "additionalProperties": false,
    }),
)]
#[case::fixed_argv(
    false,
    json!({ "type": "object", "properties": {}, "additionalProperties": false }),
)]
fn schema_follows_allow_args(#[case] allow_args: bool, #[case] expected: Value) {
    let h = handler(
        "c",
        json!({ "argv": ["true"], "tool": tool_block("mutations", allow_args) }),
    );

    assert_eq!(h.schema(), expected);
}

#[rstest]
#[case::read_only("read_only", ToolEffect::ReadOnly)]
#[case::network("network", ToolEffect::Network)]
#[case::mutations("mutations", ToolEffect::Mutations)]
#[case::mutations_and_network("mutations_and_network", ToolEffect::MutationsAndNetwork)]
fn effect_is_the_declared_effect(#[case] declared: &str, #[case] expected: ToolEffect) {
    let h = handler(
        "c",
        json!({ "argv": ["true"], "tool": tool_block(declared, false) }),
    );

    assert_eq!(h.effect(), expected);
}

#[test]
fn new_returns_none_for_a_command_without_a_tool_block() {
    let built = CommandToolHandler::new(
        "plain",
        &spec(json!({ "argv": ["true"] })),
        ShellExecutor::default(),
    )
    .expect("a plain command builds");

    assert!(built.is_none());
}

#[test]
fn new_refuses_an_env_value_that_is_still_a_secret_handle() {
    let command = spec(json!({
        "argv": ["true"],
        "env": { "TOKEN": { "$secret": "API_TOKEN" } },
        "tool": tool_block("mutations", false),
    }));

    let built = CommandToolHandler::new("c", &command, ShellExecutor::default());

    assert!(
        built.is_err(),
        "an unresolved secret must not reach a child"
    );
}

#[test]
fn command_tool_handlers_skip_commands_without_a_tool_block() {
    let commands: BTreeMap<String, CommandSpec> = [
        (
            "a_tool",
            json!({ "argv": ["true"], "tool": tool_block("mutations", false) }),
        ),
        ("b_plain", json!({ "argv": ["true"] })),
        (
            "c_tool",
            json!({ "argv": ["true"], "tool": tool_block("network", true) }),
        ),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_string(), spec(value)))
    .collect();

    let handlers = command_tool_handlers(&commands, &ShellExecutor::default(), default_tail())
        .expect("literal commands build");

    let names: Vec<&str> = handlers.iter().map(|h| h.name()).collect();
    assert_eq!(names, ["cmd.a_tool", "cmd.c_tool"]);
}

#[cfg(unix)]
#[rstest]
#[case::args_on_a_fixed_argv(false, json!({ "args": ["x"] }))]
#[case::empty_args_on_a_fixed_argv(false, json!({ "args": [] }))]
#[case::null_args_on_a_fixed_argv(false, json!({ "args": null }))]
#[case::unknown_key_on_a_fixed_argv(false, json!({ "extra": 1 }))]
#[case::args_not_an_array(true, json!({ "args": "x" }))]
#[case::args_not_strings(true, json!({ "args": [1] }))]
#[case::unknown_key(true, json!({ "extra": true }))]
#[case::not_an_object(true, json!(["x"]))]
#[tokio::test]
async fn invalid_args_are_refused_before_any_process_starts(
    #[case] allow_args: bool,
    #[case] args: Value,
) {
    let dir = tmp();
    let marker = dir.path().join("ran");
    let h = handler(
        "touch",
        json!({ "argv": ["touch", marker], "tool": tool_block("mutations", allow_args) }),
    );

    let got = h.invoke(ToolInvocation::for_test("c1"), args).await;

    match got {
        Err(ToolError::InvalidArgs { name, .. }) => assert_eq!(name, "cmd.touch"),
        other => panic!("expected InvalidArgs, got {other:?}"),
    }
    assert!(!marker.exists(), "the command ran despite invalid args");
}

#[cfg(unix)]
#[tokio::test]
async fn allowed_args_are_appended_to_the_fixed_argv() {
    let h = handler(
        "echo",
        json!({ "argv": ["echo", "fixed"], "tool": tool_block("mutations", true) }),
    );

    let out = h
        .invoke(
            ToolInvocation::for_test("c1"),
            json!({ "args": ["one", "two words"] }),
        )
        .await
        .expect("echo succeeds");

    assert!(out.contains("fixed one two words"), "{out}");
    assert!(out.contains("exit_code: 0"), "{out}");
}

#[cfg(unix)]
#[tokio::test]
async fn successful_output_includes_non_empty_stderr() {
    let h = handler(
        "both",
        json!({
            "argv": ["sh", "-c", "echo out-text; echo warn-text >&2"],
            "tool": tool_block("mutations", false),
        }),
    );

    // `{}` is the whole argument set of a fixed-argv command.
    let out = h
        .invoke(ToolInvocation::for_test("c1"), json!({}))
        .await
        .expect("exit 0 is a success");

    assert!(out.contains("exit_code: 0"), "{out}");
    assert!(out.contains("out-text"), "{out}");
    assert!(out.contains("warn-text"), "{out}");
}

#[tokio::test]
async fn missing_program_is_an_invocation_error() {
    let h = handler(
        "missing",
        json!({ "argv": ["/nonexistent-orno-bin"], "tool": tool_block("mutations", false) }),
    );

    let got = h.invoke(ToolInvocation::for_test("c1"), json!({})).await;

    expect_invocation_error(got, "cmd.missing");
}

#[cfg(unix)]
#[tokio::test]
async fn command_env_reaches_the_child() {
    let h = handler(
        "greet",
        json!({
            "argv": ["sh", "-c", "echo \"$GREETING\""],
            "env": { "GREETING": "hello-from-command-tools" },
            "tool": tool_block("mutations", false),
        }),
    );

    let out = h
        .invoke(ToolInvocation::for_test("c1"), json!({}))
        .await
        .expect("sh succeeds");

    assert!(out.contains("hello-from-command-tools"), "{out}");
}

#[cfg(unix)]
#[tokio::test]
async fn non_zero_exit_is_recoverable_with_the_code_and_stderr() {
    let h = handler(
        "fail",
        json!({
            "argv": ["sh", "-c", "echo boom >&2; exit 3"],
            "tool": tool_block("mutations", false),
        }),
    );

    let (kind, message) =
        expect_recoverable(h.invoke(ToolInvocation::for_test("c1"), json!({})).await);

    assert_eq!(kind, RecoverableKind::ToolReported);
    assert!(message.contains("exit code 3"), "{message}");
    assert!(message.contains("boom"), "{message}");
}

#[cfg(unix)]
#[tokio::test]
async fn non_zero_exit_includes_the_stdout_tail() {
    let h = handler(
        "fail",
        json!({
            "argv": ["sh", "-c", "echo partial-out; echo bad-input >&2; exit 2"],
            "tool": tool_block("mutations", false),
        }),
    );

    let (kind, message) =
        expect_recoverable(h.invoke(ToolInvocation::for_test("c1"), json!({})).await);

    assert_eq!(kind, RecoverableKind::ToolReported);
    assert!(message.contains("exit code 2"), "{message}");
    assert!(message.contains("bad-input"), "{message}");
    assert!(message.contains("partial-out"), "{message}");
}

/// The stderr section of a failure message whose command wrote no stdout.
fn stderr_tail(message: &str) -> &str {
    message
        .split_once("stderr (tail):\n")
        .unwrap_or_else(|| panic!("no stderr tail in {message:?}"))
        .1
}

#[cfg(unix)]
#[tokio::test]
async fn non_zero_exit_keeps_only_the_stderr_tail() {
    // 21 000 bytes of 3-byte `€` between the markers, so a raw 2 KiB byte cut lands mid-char.
    let h = handler(
        "noisy",
        json!({
            "argv": ["sh", "-c",
                "echo HEAD-START >&2; yes € | head -n 7000 | tr -d '\\n' >&2; echo TAIL-END >&2; exit 1"],
            "tool": tool_block("mutations", false),
        }),
    );

    let (_, message) =
        expect_recoverable(h.invoke(ToolInvocation::for_test("c1"), json!({})).await);

    assert!(message.contains("TAIL-END"), "the tail must survive");
    assert!(
        message.contains("€€€"),
        "the multibyte filler is kept whole"
    );
    assert!(
        !message.contains('\u{FFFD}'),
        "the cut split a character: a lossy decode left U+FFFD"
    );
    assert!(!message.contains("HEAD-START"), "the head must be cut");
    let tail = stderr_tail(&message);
    assert!(
        tail.len() <= default_tail(),
        "tail is {} bytes, over ctx.cmd's {}",
        tail.len(),
        default_tail()
    );
    assert!(tail.starts_with('…'), "a cut tail is marked: {tail:?}");
}

#[cfg(unix)]
#[rstest]
#[case::cut_to_the_configured_size(64, true)]
#[case::kept_whole_under_the_cap(4096, false)]
#[tokio::test]
async fn configured_stderr_tail_bytes_cap_the_command_tools_failure_tail(
    #[case] cap: usize,
    #[case] cut: bool,
) {
    let h = handler(
        "noisy",
        json!({
            "argv": ["sh", "-c", "echo HEAD-START >&2; printf '%0300d' 0 >&2; echo TAIL-END >&2; exit 1"],
            "tool": tool_block("mutations", false),
        }),
    )
    .with_stderr_tail_bytes(cap);

    let (_, message) =
        expect_recoverable(h.invoke(ToolInvocation::for_test("c1"), json!({})).await);

    let tail = stderr_tail(&message);
    assert!(tail.trim_end().ends_with("TAIL-END"), "{tail:?}");
    assert!(tail.len() <= cap, "tail is {} bytes, cap {cap}", tail.len());
    assert_eq!(tail.starts_with('…'), cut, "{tail:?}");
    assert_eq!(!tail.contains("HEAD-START"), cut, "{tail:?}");
}

// The CLI hands `--stderr-tail-bytes` to every `cmd.*` handler through this constructor.
#[cfg(unix)]
#[tokio::test]
async fn command_tool_handlers_apply_the_given_stderr_tail_bytes() {
    let commands = commands_of(&[(
        "noisy",
        json!({
            "argv": ["sh", "-c", "printf '%0300d' 0 >&2; echo TAIL-END >&2; exit 1"],
            "tool": tool_block("mutations", false),
        }),
    )]);
    let handlers = command_tool_handlers(&commands, &ShellExecutor::default(), 64)
        .expect("literal commands build");

    let (_, message) = expect_recoverable(
        handlers[0]
            .invoke(ToolInvocation::for_test("c1"), json!({}))
            .await,
    );

    let tail = stderr_tail(&message);
    assert!(tail.len() <= 64, "tail is {} bytes", tail.len());
    assert!(tail.trim_end().ends_with("TAIL-END"), "{tail:?}");
}

#[cfg(unix)]
#[tokio::test]
async fn killed_by_signal_is_recoverable_and_names_the_signal() {
    let h = handler(
        "killed",
        json!({ "argv": ["sh", "-c", "kill -9 $$"], "tool": tool_block("mutations", false) }),
    );

    let (kind, message) =
        expect_recoverable(h.invoke(ToolInvocation::for_test("c1"), json!({})).await);

    assert_eq!(kind, RecoverableKind::ToolReported);
    assert!(message.to_lowercase().contains("signal"), "{message}");
}

#[cfg(unix)]
#[tokio::test]
async fn command_timeout_is_a_recoverable_timeout() {
    let h = handler(
        "slow",
        json!({ "argv": ["sleep", "10"], "timeout_secs": 1, "tool": tool_block("mutations", false) }),
    );
    let started = Instant::now();

    let (kind, _) = expect_recoverable(h.invoke(ToolInvocation::for_test("c1"), json!({})).await);

    assert_eq!(kind, RecoverableKind::Timeout);
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "took {:?}",
        started.elapsed()
    );
}

// No `timeout_secs`: only the calling agent's deadline can stop the child.
#[cfg(unix)]
#[rstest]
#[case::already_passed(Duration::ZERO)]
#[case::soon(Duration::from_millis(300))]
#[tokio::test]
async fn caller_deadline_caps_the_command_timeout(#[case] left: Duration) {
    let h = handler(
        "slow",
        json!({ "argv": ["sleep", "10"], "tool": tool_block("mutations", false) }),
    );
    let started = Instant::now();

    let got = h
        .invoke(
            ToolInvocation {
                deadline: Some(started + left),
                ..ToolInvocation::for_test("c1")
            },
            json!({}),
        )
        .await;

    let (kind, _) = expect_recoverable(got);
    assert_eq!(kind, RecoverableKind::Timeout);
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "took {:?}",
        started.elapsed()
    );
}

#[cfg(all(unix, feature = "sandbox"))]
#[derive(Debug)]
struct DelayedSandbox {
    release_at: Instant,
    entered_at: std::sync::OnceLock<Instant>,
}

#[cfg(all(unix, feature = "sandbox"))]
impl SandboxBackend for DelayedSandbox {
    fn wrap(
        &self,
        _sandbox: &crate::sandbox::SandboxSpec,
        cwd: &Path,
        program: &str,
        args: &[String],
    ) -> Result<tokio::process::Command, crate::error::SandboxError> {
        self.entered_at.get_or_init(Instant::now);
        std::thread::sleep(self.release_at.saturating_duration_since(Instant::now()));
        let mut command = tokio::process::Command::new(program);
        command.current_dir(cwd).args(args);
        Ok(command)
    }
}

#[cfg(all(unix, feature = "sandbox"))]
#[tokio::test]
async fn command_tool_expires_before_launch_if_sandbox_preparation_crosses_the_deadline() {
    let (_temp, workspace) = worktree();
    let marker = workspace.join("launched");
    let deadline = Instant::now() + Duration::from_secs(2);
    let backend = Arc::new(DelayedSandbox {
        release_at: deadline + Duration::from_millis(25),
        entered_at: std::sync::OnceLock::new(),
    });
    let h = handler_with(
        "marker",
        json!({
            "argv": ["/bin/sh", "-c", "printf launched > launched"],
            "sandbox": { "rw": [&workspace], "network": false },
            "tool": tool_block("mutations", false),
        }),
        ShellExecutor::default().with_sandbox(Some(backend.clone())),
    );

    let result = h
        .invoke(
            ToolInvocation {
                deadline: Some(deadline),
                ..bound_to(&workspace)
            },
            json!({}),
        )
        .await;

    let entered_at = backend.entered_at.get().expect("preparation started");
    assert!(*entered_at < deadline, "preparation started too late");
    assert!(!marker.exists(), "the command launched: {result:?}");
    let (kind, message) = expect_recoverable(result);
    assert_eq!(kind, RecoverableKind::Timeout);
    assert_eq!(
        message,
        "not started: the calling agent's deadline has passed"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn command_timeout_still_applies_under_a_later_caller_deadline() {
    let h = handler(
        "slow",
        json!({ "argv": ["sleep", "10"], "timeout_secs": 1, "tool": tool_block("mutations", false) }),
    );
    let started = Instant::now();

    let got = h
        .invoke(
            ToolInvocation {
                deadline: Some(started + Duration::from_mins(1)),
                ..ToolInvocation::for_test("c1")
            },
            json!({}),
        )
        .await;

    let (kind, _) = expect_recoverable(got);
    assert_eq!(kind, RecoverableKind::Timeout);
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "took {:?}",
        started.elapsed()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn output_cap_reports_truncation_under_the_callers_ids() {
    let sink = Arc::new(InMemorySink::new());
    let shell = ShellExecutor::with_config(sink.clone(), 16, Arc::new(Redactor::default()));
    let h = handler_with(
        "loud",
        json!({ "argv": ["sh", "-c", "printf '%0200d' 0"], "tool": tool_block("mutations", false) }),
        shell,
    );

    h.invoke(
        ToolInvocation {
            run_id: "run_cmd_tools",
            node_id: "reviewer#2",
            ..ToolInvocation::for_test("c1")
        },
        json!({}),
    )
    .await
    .expect("exit 0 is a success");

    let truncated = sink
        .snapshot()
        .into_iter()
        .find_map(|env| match env.event {
            Event::NodeOutputTruncated {
                run_id,
                node_id,
                stream,
                ..
            } => Some((run_id, node_id, stream)),
            _ => None,
        })
        .expect("an over-cap stdout emits NodeOutputTruncated");
    assert_eq!(
        truncated,
        (
            "run_cmd_tools".to_string(),
            "reviewer#2".to_string(),
            "stdout".to_string()
        )
    );
}

#[cfg(unix)]
#[rstest]
#[case::caller_ro_root(true)]
#[case::ancestor_ro_root(false)]
#[tokio::test]
async fn unsandboxed_command_next_to_an_ro_root_is_denied_without_running(#[case] on_caller: bool) {
    let (_dir, base) = tree();
    let marker = base.join("src/ran");
    let h = handler(
        "touch",
        json!({ "argv": ["touch", marker], "tool": tool_block("mutations", false) }),
    );
    let caller_roots = if on_caller {
        vec![Root::rw(&base), Root::ro(base.join("vendor"))]
    } else {
        vec![Root::rw(&base)]
    };
    let ancestors: Vec<Arc<[Root]>> = if on_caller {
        Vec::new()
    } else {
        vec![Arc::from(vec![Root::ro(base.join("vendor"))])]
    };

    let got = h
        .invoke(
            ToolInvocation {
                ancestor_roots: &ancestors,
                ..ToolInvocation::for_test_with_roots("c1", &caller_roots)
            },
            json!({}),
        )
        .await;

    assert_read_only_root_denial(&got);
    assert!(!marker.exists(), "the command ran unconfined");
}

#[cfg(unix)]
#[tokio::test]
async fn unsandboxed_command_runs_next_to_rw_roots_only() {
    let (_dir, base) = tree();
    let roots = vec![Root::rw(&base)];
    let h = handler(
        "echo",
        json!({ "argv": ["echo", "rw-only"], "tool": tool_block("mutations", false) }),
    );

    let out = h
        .invoke(ToolInvocation::for_test_with_roots("c1", &roots), json!({}))
        .await
        .expect("no ro root, nothing to protect");

    assert!(out.contains("rw-only"), "{out}");
}

// Caller roots: rw `base`, ro `base/vendor`. The denial precedes bwrap, so none is needed.
#[cfg(unix)]
#[rstest]
#[case::rw_equal_to_the_ro_root("vendor")]
#[case::rw_containing_the_ro_root("")]
#[case::rw_inside_the_ro_root("vendor/x")]
#[tokio::test]
async fn sandbox_rw_overlapping_an_ro_root_is_denied(#[case] rw: &str) {
    let (_dir, base) = tree();
    let roots = vec![Root::rw(&base), Root::ro(base.join("vendor"))];
    let rw_path = if rw.is_empty() {
        base.clone()
    } else {
        base.join(rw)
    };
    let h = handler(
        "gen",
        json!({
            "argv": ["true"],
            "sandbox": { "ro": [here()], "rw": [rw_path], "network": false },
            "tool": tool_block("mutations", false),
        }),
    );

    let got = h
        .invoke(ToolInvocation::for_test_with_roots("c1", &roots), json!({}))
        .await;

    assert_read_only_root_denial(&got);
}

#[cfg(unix)]
#[tokio::test]
async fn sandbox_rw_overlapping_an_ancestor_ro_root_is_denied() {
    let (_dir, base) = tree();
    let roots = vec![Root::rw(&base)];
    let ancestors: Vec<Arc<[Root]>> = vec![Arc::from(vec![Root::ro(base.join("vendor"))])];
    let h = handler(
        "gen",
        json!({
            "argv": ["true"],
            "sandbox": { "ro": [here()], "rw": [base.join("vendor/x")], "network": false },
            "tool": tool_block("mutations", false),
        }),
    );

    let got = h
        .invoke(
            ToolInvocation {
                ancestor_roots: &ancestors,
                ..ToolInvocation::for_test_with_roots("c1", &roots)
            },
            json!({}),
        )
        .await;

    assert_read_only_root_denial(&got);
}

// Lexically under `src`, canonically the ro root.
#[cfg(unix)]
#[tokio::test]
async fn sandbox_rw_symlinked_into_an_ro_root_is_denied() {
    let (_dir, base) = tree();
    std::os::unix::fs::symlink(base.join("vendor"), base.join("src/link")).expect("symlink");
    let roots = vec![Root::rw(&base), Root::ro(base.join("vendor"))];
    let h = handler(
        "gen",
        json!({
            "argv": ["true"],
            "sandbox": { "ro": [here()], "rw": [base.join("src/link")], "network": false },
            "tool": tool_block("mutations", false),
        }),
    );

    let got = h
        .invoke(ToolInvocation::for_test_with_roots("c1", &roots), json!({}))
        .await;

    assert_read_only_root_denial(&got);
}

// Caller roots: rw `base`, ro `base/vendor`; neither command can write into `vendor`.
#[rstest]
#[case::read_only_command(None)]
#[case::rw_beside_the_ro_root(Some("src"))]
#[tokio::test]
async fn sandboxed_command_clear_of_ro_roots_runs(#[case] rw: Option<&str>) {
    let Some(bwrap) = bwrap_or_skip("sandboxed_command_clear_of_ro_roots_runs") else {
        return;
    };
    let (_dir, base) = tree();
    let roots = vec![Root::rw(&base), Root::ro(base.join("vendor"))];
    let rw: Vec<PathBuf> = rw.map(|sub| base.join(sub)).into_iter().collect();
    let effect = if rw.is_empty() {
        "read_only"
    } else {
        "mutations"
    };
    let h = handler_with(
        "probe",
        json!({
            "argv": ["echo", "sandboxed-ok"],
            "sandbox": { "ro": [here()], "rw": rw, "network": false },
            "tool": tool_block(effect, false),
        }),
        ShellExecutor::default().with_sandbox(Some(bwrap)),
    );

    let out = h
        .invoke(ToolInvocation::for_test_with_roots("c1", &roots), json!({}))
        .await
        .expect("no rw path touches the ro root");

    assert!(out.contains("sandboxed-ok"), "{out}");
}

// A handler that dropped the sandbox would run `touch` unconfined here.
#[cfg(unix)]
#[tokio::test]
async fn sandboxed_command_without_bwrap_is_denied_as_sandbox_unavailable() {
    let dir = tmp();
    let marker = dir.path().join("ran");
    let h = handler(
        "touch",
        json!({
            "argv": ["touch", marker],
            "sandbox": { "ro": [here()], "rw": [], "network": false },
            "tool": tool_block("read_only", false),
        }),
    );

    let got = h.invoke(ToolInvocation::for_test("c1"), json!({})).await;

    assert!(
        matches!(
            got,
            Err(ToolError::Denied {
                code: ToolDenialCode::SandboxUnavailable,
                ..
            })
        ),
        "expected a sandbox_unavailable denial like Bash's, got {got:?}",
    );
    assert!(!marker.exists(), "the command ran unconfined");
}

#[tokio::test]
async fn sandboxed_read_only_command_cannot_write_its_ro_path() {
    let Some(bwrap) = bwrap_or_skip("sandboxed_read_only_command_cannot_write_its_ro_path") else {
        return;
    };
    let dir = tmp();
    let ro = dir.path().canonicalize().expect("canonical tempdir");
    let h = handler_with(
        "scribble",
        json!({
            "argv": ["sh", "-c", "touch \"$1/x\"", "sh", ro],
            // An untranslated EROFS message, whatever the host's LANG.
            "env": { "LC_ALL": "C" },
            "sandbox": { "ro": [ro, here()], "rw": [], "network": false },
            "tool": tool_block("read_only", false),
        }),
        ShellExecutor::default().with_sandbox(Some(bwrap)),
    );

    let (kind, message) =
        expect_recoverable(h.invoke(ToolInvocation::for_test("c1"), json!({})).await);

    assert_eq!(kind, RecoverableKind::ToolReported);
    assert!(message.contains("exit code"), "{message}");
    assert!(message.contains("Read-only file system"), "{message}");
    assert!(!ro.join("x").exists(), "the sandbox let a write through");
}

/// `git` with no user or system config, so the host's hooks and signing stay out.
fn git(repo: &Path, args: &[&str]) {
    let status = std::process::Command::new("git")
        .arg("-C")
        .arg(repo)
        .args([
            "-c",
            "user.name=orno-test",
            "-c",
            "user.email=orno-test@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "core.hooksPath=/dev/null",
        ])
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .status()
        .expect("git is installed");
    assert!(status.success(), "git {args:?} failed");
}

#[tokio::test]
async fn agent_reads_git_log_through_a_sandboxed_read_only_command_tool() {
    const SUBJECT: &str = "command-tools-subject-5d2e9a";
    let Some(bwrap) =
        bwrap_or_skip("agent_reads_git_log_through_a_sandboxed_read_only_command_tool")
    else {
        return;
    };
    let dir = tmp();
    let repo = dir.path().canonicalize().expect("canonical repo");
    git(&repo, &["init", "-q"]);
    git(&repo, &["commit", "-q", "--allow-empty", "-m", SUBJECT]);
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "cmd_git_log", json!({}))]),
        text_response("read the log"),
    ]));
    let (agent, _) = agent_with_command(
        "git_log",
        json!({
            "argv": ["git", "-C", repo, "log", "--format=%s"],
            "sandbox": { "ro": [repo, here()], "rw": [], "network": false },
            "tool": { "description": "Recent commit subjects.", "effect": "read_only" },
        }),
        &ShellExecutor::default().with_sandbox(Some(bwrap)),
        transport.clone(),
    );

    let out = agent
        .run("run_test", "n", loop_request("cmd.git_log"))
        .await
        .result
        .expect("a read_only command passes both gates");

    assert_eq!(out.content, "read the log");
    assert!(
        transport.tools_seen()[0].iter().any(|t| t == "cmd_git_log"),
        "the model is offered the wire name: {:?}",
        transport.tools_seen()[0],
    );
    let fed_back = last_tool_result(&transport, 1);
    assert!(fed_back.contains(SUBJECT), "{fed_back}");
}

#[cfg(unix)]
#[tokio::test]
async fn non_zero_exit_reaches_the_model_and_the_agent_finishes() {
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "cmd_fail", json!({}))]),
        text_response("it failed with 3"),
    ]));
    let (agent, _) = agent_with_command(
        "fail",
        json!({
            "argv": ["sh", "-c", "echo boom >&2; exit 3"],
            "tool": tool_block("mutations_and_network", false),
        }),
        &ShellExecutor::default(),
        transport.clone(),
    );
    let mut req = loop_request("cmd.fail");
    req.policy.allow_mutations = true;
    req.policy.allow_network = true;

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("a failing command is recoverable");

    assert_eq!(out.content, "it failed with 3");
    let fed_back = last_tool_result(&transport, 1);
    assert!(fed_back.contains("exit code 3"), "{fed_back}");
    assert!(fed_back.contains("boom"), "{fed_back}");
}

/// `cmd.touch` with a fixed argv that creates `marker`, so a run leaves evidence.
fn fixed_touch_agent(
    marker: &Path,
    transport: Arc<RecordingScriptedTransport>,
) -> (LoopAgent, Arc<InMemorySink>) {
    agent_with_command(
        "touch",
        json!({ "argv": ["touch", marker], "tool": tool_block("mutations", false) }),
        &ShellExecutor::default(),
        transport,
    )
}

#[cfg(unix)]
#[tokio::test]
async fn args_on_a_fixed_command_end_the_run_without_parse_retries() {
    let dir = tmp();
    let marker = dir.path().join("ran");
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "cmd_touch", json!({ "args": ["x"] }))]),
        text_response("never"),
    ]));
    let (agent, _) = fixed_touch_agent(&marker, transport);
    let mut req = loop_request("cmd.touch");
    req.policy.allow_mutations = true;
    req.policy.max_parse_retries = 0;

    let err = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("args on a fixed command are invalid");

    // The loop reports the name the model called, as for every other tool.
    match err {
        AgentError::ParseFailed { tool, .. } => assert_eq!(tool, "cmd_touch"),
        other => panic!("expected ParseFailed, got {other:?}"),
    }
    assert!(!marker.exists(), "the command ran despite invalid args");
}

#[cfg(unix)]
#[tokio::test]
async fn args_on_a_fixed_command_are_fed_back_within_parse_retries() {
    let dir = tmp();
    let marker = dir.path().join("ran");
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "cmd_touch", json!({ "args": ["x"] }))]),
        text_response("dropping the args"),
    ]));
    let (agent, _) = fixed_touch_agent(&marker, transport.clone());
    let mut req = loop_request("cmd.touch");
    req.policy.allow_mutations = true;
    req.policy.max_parse_retries = 1;

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("the first parse error is fed back");

    assert_eq!(out.content, "dropping the args");
    let fed_back = last_tool_result(&transport, 1);
    assert!(fed_back.starts_with("tool args invalid"), "{fed_back}");
    assert!(!marker.exists(), "the command ran despite invalid args");
}

#[cfg(unix)]
#[tokio::test]
async fn mutations_command_tool_is_denied_by_the_effect_gate_and_never_runs() {
    let dir = tmp();
    let marker = dir.path().join("ran");
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "cmd_touch", json!({}))]),
        text_response("not allowed"),
    ]));
    let (agent, sink) = fixed_touch_agent(&marker, transport.clone());
    let mut req = loop_request("cmd.touch");
    req.policy.allow_mutations = false;

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("an effect denial is fed back, not terminal");

    assert_eq!(out.content, "not allowed");
    assert!(!marker.exists(), "a denied command must not run");
    assert!(
        last_tool_result(&transport, 1).contains("allow_mutations=false"),
        "the model is told which gate refused",
    );
    let denial = sink
        .snapshot()
        .into_iter()
        .find_map(|env| match env.event {
            Event::ToolDenied {
                tool_name,
                reason_code,
                ..
            } => Some((tool_name, reason_code)),
            _ => None,
        })
        .expect("the gate emits ToolDenied");
    assert_eq!(
        denial,
        ("cmd.touch".to_string(), ToolDenialCode::EffectDisallowed)
    );
}

// The loop feeds back only a recoverable error's message, so the Timeout kind itself is
// pinned by the handler tests; here only the deadline can end `sleep 10` within 5 s.
#[cfg(unix)]
#[tokio::test]
async fn agent_call_deadline_stops_a_running_command_tool() {
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "cmd_slow", json!({}))]),
        text_response("gave up waiting"),
    ]));
    let (agent, _) = agent_with_command(
        "slow",
        json!({ "argv": ["sleep", "10"], "tool": tool_block("mutations", false) }),
        &ShellExecutor::default(),
        transport.clone(),
    );
    let started = Instant::now();
    let mut req = loop_request("cmd.slow");
    req.policy.allow_mutations = true;
    req.deadline = Some(started + Duration::from_millis(500));

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("a timed-out command is recoverable");

    assert_eq!(out.content, "gave up waiting");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "took {:?}",
        started.elapsed()
    );
    let fed_back = last_tool_result(&transport, 1);
    assert!(fed_back.starts_with("error: "), "{fed_back}");
    assert!(
        !fed_back.contains("exit code"),
        "a timeout is not an exit: {fed_back}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn workspace_bound_command_tool_runs_in_the_worktree() {
    let (_wt, dir) = worktree();
    let h = handler(
        "where",
        json!({ "argv": ["pwd"], "tool": tool_block("read_only", false) }),
    );

    let out = h
        .invoke(bound_to(&dir), json!({}))
        .await
        .expect("pwd succeeds");

    assert_eq!(printed_dir(&out), dir);
}

#[cfg(unix)]
#[tokio::test]
async fn workspace_bound_command_tool_writes_relative_paths_into_the_worktree() {
    const FILE: &str = "command-tools-unsandboxed-relative-write.txt";
    let (_wt, dir) = worktree();
    let stray = RemoveOnDrop(here().join(FILE));
    let h = handler(
        "write",
        json!({
            "argv": ["sh", "-c", format!("echo x > {FILE}")],
            "tool": tool_block("mutations", false),
        }),
    );

    h.invoke(bound_to(&dir), json!({}))
        .await
        .expect("the write succeeds");

    assert!(dir.join(FILE).exists(), "the file is not in the worktree");
    assert!(!stray.0.exists(), "the file landed in orno's own cwd");
}

#[cfg(unix)]
#[tokio::test]
async fn unbound_command_tool_still_runs_in_the_process_cwd() {
    let h = handler(
        "where",
        json!({ "argv": ["pwd"], "tool": tool_block("read_only", false) }),
    );

    let out = h
        .invoke(
            ToolInvocation {
                workspace: None,
                ..ToolInvocation::for_test("c1")
            },
            json!({}),
        )
        .await
        .expect("pwd succeeds");

    assert_eq!(printed_dir(&out), here());
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[tokio::test]
async fn workspace_bound_sandboxed_read_only_command_tool_cannot_write_the_worktree() {
    let bwrap = Arc::new(Bwrap::locate().expect("bubblewrap required"));
    let (_wt, dir) = worktree();
    let sentinel = dir.join("sentinel");
    std::fs::write(&sentinel, "original").expect("sentinel");
    let h = handler_with(
        "probe",
        json!({
            "argv": ["sh", "-c", "test \"$(cat sentinel)\" = original || exit 2; \
                pwd; (printf changed > sentinel) 2>/dev/null || echo write-refused"],
            "sandbox": { "ro": [here()], "rw": [], "network": false },
            "tool": tool_block("read_only", false),
        }),
        ShellExecutor::default().with_sandbox(Some(bwrap)),
    );

    let out = h
        .invoke(bound_to(&dir), json!({}))
        .await
        .expect("the probe itself exits 0");

    assert_eq!(printed_dir(&out), dir);
    assert!(out.contains("write-refused"), "{out}");
    assert_eq!(
        std::fs::read_to_string(sentinel).expect("sentinel"),
        "original"
    );
}

// `rw` names orno's own cwd, the "main checkout" a bound call must move off, as ctx.cmd's
// rebase does; bwrap needs absolute mounts, so `"."` is spelled as that absolute path.
#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[tokio::test]
async fn workspace_bound_sandboxed_mutations_command_tool_writes_the_worktree_not_the_main_dir() {
    let bwrap = Arc::new(Bwrap::locate().expect("bubblewrap required"));
    let (_wt, dir) = worktree();
    let file = dir
        .file_name()
        .expect("unique name")
        .to_str()
        .expect("UTF-8 name");
    let stray = RemoveOnDrop(here().join(file));
    let h = handler_with(
        "write",
        json!({
            "argv": ["sh", "-c", "pwd; printf written > \"$1\"", "probe", file],
            "sandbox": { "ro": [], "rw": [here()], "network": false },
            "tool": tool_block("mutations", false),
        }),
        ShellExecutor::default().with_sandbox(Some(bwrap)),
    );

    let output = h
        .invoke(bound_to(&dir), json!({}))
        .await
        .expect("the worktree is writable");

    assert_eq!(printed_dir(&output), dir);
    assert_eq!(
        std::fs::read_to_string(dir.join(file)).expect("worktree output"),
        "written"
    );
    assert!(!stray.0.exists(), "the main dir was written");
}

// The unmoved `rw` (orno's cwd) is clear of `dir/vendor`; only the sandbox rebased onto the
// worktree overlaps it. The denial precedes bwrap, so none is needed.
#[cfg(unix)]
#[rstest]
#[case::ordinary_denial(None)]
#[case::mount_rebase(Some(Probe::RebaseMount))]
#[case::old_root(Some(Probe::RebaseOldRoot))]
#[case::current_dir(Some(Probe::RebaseCurrentDir))]
#[case::overlap_writable_mount(Some(Probe::CommandOverlapMount))]
#[case::overlap_read_only_root(Some(Probe::CommandOverlapRoot))]
#[tokio::test(flavor = "current_thread")]
async fn workspace_bound_sandbox_rw_moved_over_an_ro_root_is_denied_without_running(
    #[case] probe: Option<Probe>,
) {
    let (_wt, dir) = worktree();
    let relative = dir.file_name().expect("unique name");
    let source_mount = here().join(relative);
    let ro_root = dir.join(relative);
    std::fs::create_dir(&ro_root).expect("mkdir read-only root");
    let roots = [Root::rw(&dir), Root::ro(&ro_root)];
    let marker = dir.join("ran");
    let h = handler(
        "touch",
        json!({
            "argv": ["touch", marker],
            "sandbox": { "ro": [], "rw": [source_mount], "network": false },
            "tool": tool_block("mutations", false),
        }),
    );

    let invoke = h.invoke(
        ToolInvocation {
            workspace: Some(&dir),
            ..ToolInvocation::for_test_with_roots("c1", &roots)
        },
        json!({}),
    );
    let got = match probe {
        Some(probe @ (Probe::CommandOverlapMount | Probe::CommandOverlapRoot)) => {
            with_heartbeat(probe, &ro_root, invoke).await
        },
        Some(probe) => with_heartbeat(probe, &dir, invoke).await,
        None => invoke.await,
    };

    assert_read_only_root_denial(&got);
    assert!(!marker.exists(), "the command ran over an ro root");
}

// A read_only command keeps the worktree out of `rw`, so an `ro` root inside it is no conflict.
#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[tokio::test]
async fn workspace_bound_sandboxed_read_only_command_tool_runs_beside_an_ro_root() {
    let bwrap = Arc::new(Bwrap::locate().expect("bubblewrap required"));
    let (_wt, dir) = worktree();
    std::fs::create_dir(dir.join("vendor")).expect("mkdir vendor");
    let roots = vec![Root::rw(&dir), Root::ro(dir.join("vendor"))];
    let h = handler_with(
        "where",
        json!({
            "argv": ["pwd"],
            "sandbox": { "ro": [here()], "rw": [], "network": false },
            "tool": tool_block("read_only", false),
        }),
        ShellExecutor::default().with_sandbox(Some(bwrap)),
    );

    let out = h
        .invoke(
            ToolInvocation {
                workspace: Some(&dir),
                ..ToolInvocation::for_test_with_roots("c1", &roots)
            },
            json!({}),
        )
        .await
        .expect("a read_only command never writes the ro root");

    assert_eq!(printed_dir(&out), dir);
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

#[cfg(unix)]
#[tokio::test]
async fn subagent_child_runs_command_tools_in_the_parents_worktree() {
    let (_wt, dir) = worktree();
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "cmd_where", json!({}))]),
        text_response("child done"),
    ]));
    let (agent, sink) = agent_with_command(
        "where",
        json!({ "argv": ["pwd"], "tool": tool_block("read_only", false) }),
        &ShellExecutor::default(),
        transport.clone(),
    );
    let agent = Arc::new(agent);
    let subagent = SubagentHandler::new(
        "subagent.child".into(),
        "child".into(),
        child_calling("cmd.where"),
        Arc::<LoopAgent>::downgrade(&agent),
        sink,
    );

    let out = subagent
        .invoke(bound_to(&dir), json!({ "prompt": "where are you?" }))
        .await
        .expect("the child answers");

    assert_eq!(out, "child done");
    assert_eq!(printed_dir(&last_tool_result(&transport, 1)), dir);
}

fn email_redaction() -> Arc<ResolvedMiddleware> {
    Arc::new(ResolvedMiddleware {
        pii: Some(PiiSettings {
            recognizers: vec![Recognizer::Email {
                id: "email".into(),
                action: PrivacyAction::Redact,
            }],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    })
}

// A substituted argv entry would run a different command than the model asked for, so the
// call is refused like Bash's `command`; the marker proves no process started.
#[cfg(unix)]
#[rstest]
#[case::run_credential_in_the_redactor("s3cr3t-token-value-9f2e", false)]
#[case::email_under_pii_middleware("cmd-args-owner@example.test", true)]
#[tokio::test]
async fn secret_in_command_tools_args_is_privacy_blocked_before_running(
    #[case] secret: &str,
    #[case] pii: bool,
) {
    let dir = tmp();
    let marker = dir.path().join("ran");
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        // Behind a harmless flag, so protection must cover every `args` index, not just the first.
        tool_calls_response(&[("c1", "cmd_note", json!({ "args": ["--flag", secret] }))]),
        text_response("never"),
    ]));
    let commands = commands_of(&[(
        "note",
        json!({
            "argv": ["sh", "-c", "touch \"$0\"", marker],
            "tool": tool_block("mutations", true),
        }),
    )]);
    let tools = command_tool_handlers(&commands, &ShellExecutor::default(), default_tail())
        .expect("literal commands build");
    let secrets: BTreeMap<String, String> = if pii {
        BTreeMap::new()
    } else {
        [("NOTE_TOKEN".to_string(), secret.to_string())].into()
    };
    let agent = LoopAgent::new(LoopAgentConfig {
        transport,
        sink: Arc::new(InMemorySink::new()),
        redactor: Arc::new(Redactor::new(&secrets)),
        body_excerpt_max_bytes: 256,
        tools,
    });
    let mut req = loop_request("cmd.note");
    req.policy.allow_mutations = true;
    if pii {
        req.middleware = email_redaction();
    }

    let err = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("a rewritten argv entry must not run");

    match err {
        AgentError::PrivacyBlocked { decision } => assert_eq!(
            decision.disposition,
            Disposition::Blocked(BlockReason::Identity)
        ),
        other => panic!("expected an identity privacy block, got {other:?}"),
    }
    assert!(!marker.exists(), "the command ran with substituted args");
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[tokio::test]
#[expect(
    clippy::print_stdout,
    reason = "the Linux gate checks real sandbox execution"
)]
async fn workspace_bound_agent_bash_cannot_change_a_read_only_sentinel() {
    use crate::node::agent::AgentExecutor;
    use crate::node::{AgentNodeRequest, NodeExecutor, NodeRequest};

    let (main, main_dir) = worktree();
    let (_wt, dir) = worktree();
    for path in [main.path(), &dir] {
        std::fs::write(path.join("sentinel"), "original").expect("sentinel");
    }
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[(
            "c1",
            "Bash",
            json!({ "command": "test \"$(cat sentinel)\" = original || exit 2; \
                (printf changed > sentinel) 2>/dev/null && echo wrote || echo refused" }),
        )]),
        text_response("done"),
    ]));
    let bwrap = Arc::new(Bwrap::locate().expect("bubblewrap required"));
    let tools: Vec<Arc<dyn ToolHandler>> = vec![Arc::new(BashHandler::with_sandbox(Some(bwrap)))];
    let agent = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), tools);
    let mut config = child_agent_config();
    config.allowed_tools = vec!["Bash".into()];
    config.policy.max_iterations = 3;
    config.policy.max_tool_calls = 2;
    config.policy.allow_mutations = true;
    config.policy.allow_network = true;
    config.policy.roots = vec![Root::rw(&main_dir)];
    config.policy.sandbox = Some(crate::sandbox::SandboxSpec {
        ro: vec![main_dir],
        rw: vec![],
        network: false,
    });
    let mut request =
        AgentNodeRequest::for_call("coder", "probe".into(), &config, None).expect("agent request");
    request.bind_workspace(&dir);

    AgentExecutor::from_agent(Arc::new(agent))
        .execute("run_test", "n", NodeRequest::Agent(Box::new(request)))
        .await
        .expect("the probe ran to completion");

    let result = last_tool_result(&transport, 1);
    assert!(result.contains("refused"), "{result}");
    assert_eq!(
        std::fs::read_to_string(dir.join("sentinel")).expect("worktree sentinel"),
        "original"
    );
    assert_eq!(
        std::fs::read_to_string(main.path().join("sentinel")).expect("main sentinel"),
        "original"
    );
    println!("bwrap_executed: workspace_agent_bash");
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[tokio::test]
async fn workspace_bound_agent_bash_keeps_an_aliased_workspace_mount_read_only() {
    use crate::node::agent::AgentExecutor;
    use crate::node::{AgentNodeRequest, NodeExecutor, NodeRequest};

    let (_main, main) = worktree();
    let (_workspace, workspace) = worktree();
    let aliases = tmp();
    let alias = aliases.path().join("workspace");
    std::os::unix::fs::symlink(&workspace, &alias).expect("workspace alias");
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "Bash", json!({ "command": "true" }))]),
        text_response("done"),
    ]));
    let echo = Arc::new(Bwrap::at(Path::new("/bin/echo")).expect("echo is executable"));
    let tools: Vec<Arc<dyn ToolHandler>> = vec![Arc::new(BashHandler::with_sandbox(Some(echo)))];
    let agent = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), tools);
    let mut config = child_calling("Bash");
    config.policy.allow_mutations = true;
    config.policy.allow_network = true;
    config.policy.roots = vec![Root::rw(&main)];
    config.policy.sandbox = Some(crate::sandbox::SandboxSpec {
        ro: vec![main],
        rw: vec![],
        network: false,
    });
    let mut request = AgentNodeRequest::for_call("agent", "inspect mounts".into(), &config, None)
        .expect("agent request");
    request.bind_workspace(&alias);

    AgentExecutor::from_agent(Arc::new(agent))
        .execute("run_test", "n", NodeRequest::Agent(Box::new(request)))
        .await
        .expect("the probe ran to completion");

    let result = last_tool_result(&transport, 1);
    let writable = format!(" --bind {0} {0} ", workspace.display());
    let read_only = format!(" --ro-bind {0} {0} ", workspace.display());
    assert!(!result.contains(&writable), "{result}");
    assert!(result.contains(&read_only), "{result}");
}

/// Runs agent Bash under an echoing backend that prints the mounts it was asked for.
#[cfg(all(feature = "sandbox", target_os = "linux"))]
async fn mounts_bash_receives(
    main: PathBuf,
    bind: impl FnOnce(&mut crate::node::AgentNodeRequest),
) -> Result<String, String> {
    use crate::node::agent::AgentExecutor;
    use crate::node::{AgentNodeRequest, NodeExecutor, NodeRequest};

    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "Bash", json!({ "command": "true" }))]),
        text_response("done"),
    ]));
    let echo = Arc::new(Bwrap::at(Path::new("/bin/echo")).expect("echo is executable"));
    let tools: Vec<Arc<dyn ToolHandler>> = vec![Arc::new(BashHandler::with_sandbox(Some(echo)))];
    let agent = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), tools);
    let mut config = child_calling("Bash");
    config.policy.allow_mutations = true;
    config.policy.allow_network = true;
    config.policy.roots = vec![Root::rw(&main)];
    config.policy.sandbox = Some(crate::sandbox::SandboxSpec {
        ro: vec![main],
        rw: vec![],
        network: false,
    });
    let mut request = AgentNodeRequest::for_call("agent", "inspect mounts".into(), &config, None)
        .expect("agent request");
    bind(&mut request);

    AgentExecutor::from_agent(Arc::new(agent))
        .execute("run_test", "n", NodeRequest::Agent(Box::new(request)))
        .await
        .map_err(|error| format!("{error:?}"))?;
    Ok(last_tool_result(&transport, 1))
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
fn relink(link: &Path, target: &Path) {
    std::fs::remove_file(link).expect("remove link");
    std::os::unix::fs::symlink(target, link).expect("relink");
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
fn plant_sentinel(dir: &Path) -> PathBuf {
    let sentinel = dir.join("sentinel");
    std::fs::write(&sentinel, "original").expect("sentinel");
    sentinel
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[tokio::test]
async fn workspace_link_retargeted_after_binding_never_gets_a_writable_mount() {
    let (_main, main) = worktree();
    let (_first, first) = worktree();
    let (_second, second) = worktree();
    let sentinels = [plant_sentinel(&first), plant_sentinel(&second)];
    let links = tmp();
    let link = links.path().join("workspace");
    std::os::unix::fs::symlink(&first, &link).expect("workspace link");

    let result = mounts_bash_receives(main, |request| {
        request.bind_workspace(&link);
        relink(&link, &second);
    })
    .await
    .expect("the retargeted workspace stays read-only");

    for dir in [&first, &second] {
        let writable = format!(" --bind {0} {0} ", dir.display());
        assert!(!result.contains(&writable), "{result}");
    }
    let read_only = format!(" --ro-bind {0} {0} ", first.display());
    assert!(result.contains(&read_only), "{result}");
    for sentinel in sentinels {
        assert_eq!(
            std::fs::read_to_string(sentinel).expect("sentinel"),
            "original"
        );
    }
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[tokio::test]
async fn workspace_unresolvable_when_bound_is_refused_once_it_resolves_elsewhere() {
    let (_main, main) = worktree();
    let (_first, first) = worktree();
    let (_second, second) = worktree();
    let sentinels = [plant_sentinel(&first), plant_sentinel(&second)];
    let links = tmp();
    let link = links.path().join("workspace");
    std::os::unix::fs::symlink(&first, &link).expect("workspace link");

    let result = mounts_bash_receives(main, |request| {
        let gone = link.clone();
        with_action(
            Probe::RebaseWorkspace,
            &link,
            move || std::fs::remove_file(&gone).expect("drop the link at bind time"),
            || request.bind_workspace(&link),
        );
        std::os::unix::fs::symlink(&second, &link).expect("link appears later");
    })
    .await
    .expect_err("the moved workspace is refused");

    assert!(result.contains("SandboxUnavailable"), "{result}");
    assert!(result.contains("bound read-only"), "{result}");
    for sentinel in sentinels {
        assert_eq!(
            std::fs::read_to_string(sentinel).expect("sentinel"),
            "original"
        );
    }
}

// A workspace given outside an ro root but resolving inside it stays read-only
// for the file tools, so binding must keep the root as given.
#[cfg(unix)]
#[tokio::test]
async fn bound_workspace_link_into_a_read_only_root_keeps_file_writes_denied() {
    use crate::node::AgentNodeRequest;
    use crate::tool::{EditHandler, WriteHandler};

    let tmp = tmp();
    let base = tmp.path().canonicalize().expect("canonical temp dir");
    let main = base.join("main");
    let protected = base.join("protected");
    let sub = protected.join("sub");
    std::fs::create_dir(&main).expect("main");
    std::fs::create_dir_all(&sub).expect("protected sub");
    let existing = sub.join("file.txt");
    std::fs::write(&existing, "original").expect("existing file");
    let link = base.join("link");
    std::os::unix::fs::symlink(&sub, &link).expect("workspace link");
    let mut config = child_agent_config();
    config.policy.roots = vec![Root::rw(&main), Root::ro(&protected)];
    config.policy.sandbox = Some(crate::sandbox::SandboxSpec {
        ro: vec![main, protected],
        rw: vec![],
        network: false,
    });
    let mut request =
        AgentNodeRequest::for_call("coder", "write".into(), &config, None).expect("agent request");

    request.bind_workspace(&link);

    let roots = request.policy.roots.clone();
    let write = WriteHandler
        .invoke(
            ToolInvocation::for_test_with_roots("write", &roots),
            json!({ "path": link.join("new.txt"), "content": "leaked" }),
        )
        .await;
    let edit = EditHandler
        .invoke(
            ToolInvocation::for_test_with_roots("edit", &roots),
            json!({
                "path": link.join("file.txt"),
                "old_string": "original",
                "new_string": "leaked",
            }),
        )
        .await;
    assert_read_only_root_denial(&write);
    assert_read_only_root_denial(&edit);
    assert!(!sub.join("new.txt").exists());
    assert_eq!(
        std::fs::read_to_string(&existing).expect("existing file"),
        "original"
    );
    assert_eq!(roots[0].path(), link.as_path());
}

// An unbound embed may list one ro mount by alias and by target; only a bound
// workspace that moved is refused, so the listed mounts still decide here.
#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[tokio::test]
async fn unbound_bash_with_an_ro_mount_listed_by_alias_and_target_keeps_its_rw_sibling() {
    let (_main, main) = worktree();
    let (_data, data) = worktree();
    let (_scratch, scratch) = worktree();
    let aliases = tmp();
    let alias = aliases.path().join("data");
    std::os::unix::fs::symlink(&data, &alias).expect("data alias");

    let result = mounts_bash_receives(main, |request| {
        request.policy.roots = vec![Root::rw(&alias), Root::rw(&scratch)];
        request.policy.sandbox = Some(crate::sandbox::SandboxSpec {
            ro: vec![alias.clone(), data.clone()],
            rw: vec![scratch.clone()],
            network: false,
        });
    })
    .await
    .expect("Bash runs with the listed mounts");

    let data_read_only = format!(" --ro-bind {0} {0} ", data.display());
    let data_writable = format!(" --bind {0} {0} ", data.display());
    let scratch_writable = format!(" --bind {0} {0} ", scratch.display());
    assert!(result.contains(&data_read_only), "{result}");
    assert!(!result.contains(&data_writable), "{result}");
    assert!(result.contains(&scratch_writable), "{result}");
}

#[cfg(unix)]
#[tokio::test]
async fn bash_stops_a_running_child_at_the_callers_deadline() {
    let started = Instant::now();
    let inv = ToolInvocation {
        deadline: Some(started + Duration::from_millis(400)),
        ..ToolInvocation::for_test("c1")
    };

    let result = tokio::time::timeout(
        Duration::from_secs(3),
        BashHandler::default().invoke(
            inv,
            json!({ "command": "printf started; exec sleep 8", "timeout_secs": 10 }),
        ),
    )
    .await
    .expect("the caller deadline must end Bash before the requested timeout");

    assert!(
        matches!(result, Err(ToolError::Recoverable {
            kind: RecoverableKind::Timeout, ref message, ..
        }) if message.contains("started")),
        "{result:?}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn bash_does_not_spawn_a_child_after_the_callers_deadline() {
    let (_root, root) = worktree();
    let roots = [Root::rw(&root)];
    let inv = ToolInvocation {
        roots: &roots,
        deadline: Some(Instant::now()),
        ..ToolInvocation::for_test("c1")
    };

    let result = BashHandler::default()
        .invoke(
            inv,
            json!({ "command": "touch marker", "timeout_secs": 60 }),
        )
        .await;

    assert!(
        matches!(result, Err(ToolError::Recoverable { kind: RecoverableKind::Timeout, ref message, .. })
            if message.contains("deadline")),
        "{result:?}"
    );
    assert!(
        !root.join("marker").exists(),
        "Bash launched an expired call"
    );
}

#[cfg(unix)]
#[rstest]
#[case::resolved_workdir(false)]
#[case::escaped_workdir_diagnostic(true)]
#[tokio::test]
async fn bash_checks_resolved_workdir_identities_with_a_secret_only_redactor(
    #[case] escapes: bool,
) {
    const SECRET: &str = "test-bash-private-directory";
    let (_root, root) = worktree();
    let (_other, other) = worktree();
    let hidden = if escapes { other } else { root.clone() }.join(SECRET);
    std::fs::create_dir(&hidden).expect("hidden directory");
    std::os::unix::fs::symlink(&hidden, root.join("alias")).expect("test alias");
    let redactor = Redactor::new(&BTreeMap::from([("FIXTURE".into(), SECRET.into())]));
    let roots = [Root::rw(&root)];
    let inv = ToolInvocation {
        redactor: Some(&redactor),
        roots: &roots,
        ..ToolInvocation::for_test("c1")
    };

    let result = BashHandler::default()
        .invoke(inv, json!({ "cwd": "alias", "command": "touch marker" }))
        .await;

    if escapes {
        assert!(
            matches!(
                result,
                Err(ToolError::Denied {
                    code: ToolDenialCode::OutsideRoots,
                    ..
                })
            ),
            "{result:?}"
        );
        assert!(
            !format!("{result:?}").contains(SECRET),
            "jail diagnostic quoted the secret"
        );
    } else {
        assert!(
            matches!(result, Err(ToolError::PrivacyBlocked { .. })),
            "resolved workdir must be privacy blocked"
        );
    }
    assert!(!hidden.join("marker").exists());
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[rstest]
#[case::resolved_mount_identity(true)]
#[case::failed_mount_diagnostic(false)]
#[tokio::test]
async fn bash_protects_sandbox_mounts_and_errors_with_a_secret_only_redactor(#[case] exists: bool) {
    use std::io::{Read as _, Seek as _};
    use tracing::instrument::WithSubscriber as _;

    const SECRET: &str = "test-bash-private-mount";
    let (_root, root) = worktree();
    let (_other, other) = worktree();
    let hidden = other.join(SECRET);
    if exists {
        std::fs::create_dir(&hidden).expect("hidden directory");
    }
    let redactor = Redactor::new(&BTreeMap::from([("FIXTURE".into(), SECRET.into())]));
    let roots = [Root::rw(&root), Root::ro(&hidden)];
    let sandbox = crate::sandbox::SandboxSpec {
        ro: vec![],
        rw: vec![root.clone()],
        network: false,
    };
    let inv = ToolInvocation {
        roots: &roots,
        sandbox: Some(&sandbox),
        redactor: Some(&redactor),
        ..ToolInvocation::for_test("c1")
    };
    let bwrap = Arc::new(Bwrap::locate().expect("bubblewrap required"));
    let mut trace = tempfile::tempfile().expect("trace file");
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(trace.try_clone().expect("trace writer"))
        .finish();

    let result = async {
        tracing::trace!("capturing sandbox diagnostics");
        BashHandler::with_sandbox(Some(bwrap))
            .invoke(inv, json!({ "command": "touch marker" }))
            .await
    }
    .with_subscriber(subscriber)
    .await;

    if exists {
        assert!(
            matches!(result, Err(ToolError::PrivacyBlocked { .. })),
            "resolved mount must be privacy blocked"
        );
    } else {
        assert!(matches!(
            result,
            Err(ToolError::Denied {
                code: ToolDenialCode::SandboxUnavailable,
                ..
            })
        ));
        assert!(
            !format!("{result:?}").contains(SECRET),
            "sandbox diagnostic quoted the secret"
        );
    }
    trace.rewind().expect("rewind traces");
    let mut traces = String::new();
    trace.read_to_string(&mut traces).expect("read traces");
    assert!(traces.contains("capturing sandbox diagnostics"));
    assert!(
        !traces.contains(SECRET),
        "a trace quoted the sandbox secret"
    );
    assert!(!root.join("marker").exists());
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[rstest]
#[case::default(None, "/tmp")]
#[case::explicit(Some("/tmp/explicit"), "/tmp/explicit")]
#[tokio::test]
async fn sandboxed_bash_uses_a_tmpdir_default_and_honors_explicit_overrides(
    #[case] configured: Option<&str>,
    #[case] expected: &str,
) {
    let (_root, root) = worktree();
    let roots = [Root::ro(&root)];
    let sandbox = crate::sandbox::SandboxSpec {
        ro: vec![root],
        rw: vec![],
        network: false,
    };
    let mut bash_env = crate::pipeline::BashEnv::default();
    if let Some(value) = configured {
        bash_env.set.insert(
            "TMPDIR".into(),
            crate::pipeline::SecretString::Literal(value.into()),
        );
    }
    let inv = ToolInvocation {
        roots: &roots,
        sandbox: Some(&sandbox),
        bash_env: &bash_env,
        ..ToolInvocation::for_test("c1")
    };
    let bwrap = Arc::new(Bwrap::locate().expect("bubblewrap required"));

    let result = BashHandler::with_sandbox(Some(bwrap))
        .invoke(
            inv,
            json!({ "command": "printf 'tmpdir=<%s>' \"$TMPDIR\"" }),
        )
        .await
        .expect("probe ran inside bubblewrap");

    assert!(result.contains(&format!("tmpdir=<{expected}>")), "{result}");
}

#[cfg(unix)]
#[expect(
    clippy::await_holding_lock,
    reason = "the lock serializes global trace capture readers"
)]
#[tokio::test(flavor = "current_thread")]
async fn unsandboxed_bash_does_not_quote_a_secret_root_in_its_denial_or_warning() {
    use crate::test_support::trace_capture::{
        TRACE_CAPTURE_LOCK, capture_drain, install_global_capture,
    };

    const SECRET: &str = "test-bash-private-readonly-root";
    let (_root, root) = worktree();
    let (_other, other) = worktree();
    let hidden = other.join(SECRET);
    std::fs::create_dir(&hidden).expect("hidden directory");
    let redactor = Redactor::new(&BTreeMap::from([("FIXTURE".into(), SECRET.into())]));
    let roots = [Root::rw(&root), Root::ro(&hidden)];
    let inv = ToolInvocation {
        roots: &roots,
        redactor: Some(&redactor),
        ..ToolInvocation::for_test("c1")
    };

    let _capture = TRACE_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let buffer = install_global_capture();
    let result = BashHandler::default()
        .invoke(inv, json!({ "command": "touch marker" }))
        .await;

    assert!(
        !capture_drain(&buffer).contains(SECRET),
        "warning quoted a secret root"
    );
    assert!(
        matches!(
            result,
            Err(ToolError::Denied {
                code: ToolDenialCode::ReadOnlyRoot,
                ..
            } | ToolError::PrivacyBlocked { .. })
        ),
        "the Bash invocation must be refused"
    );
    assert!(
        !format!("{result:?}").contains(SECRET),
        "denial quoted a secret root"
    );
    assert!(!root.join("marker").exists());
}

// U11 grouped repair 1 test region
#[cfg(all(unix, feature = "sandbox"))]
#[derive(Debug)]
struct BoundMountsFixture(PathBuf);

#[cfg(all(unix, feature = "sandbox"))]
impl SandboxBackend for BoundMountsFixture {
    fn wrap(
        &self,
        sandbox: &crate::sandbox::SandboxSpec,
        cwd: &Path,
        program: &str,
        args: &[String],
    ) -> Result<tokio::process::Command, crate::error::SandboxError> {
        assert_eq!(sandbox.rw.as_slice(), std::slice::from_ref(&self.0));
        assert_eq!(cwd, self.0);
        assert!(!sandbox.network);
        let mut command = tokio::process::Command::new(program);
        command.current_dir(cwd).args(args);
        Ok(command)
    }
}

#[cfg(all(unix, feature = "sandbox"))]
#[tokio::test]
async fn repair_u11_static_command_validation_defers_a_workspace_rebase() {
    use crate::pipeline::PipelineSpec;

    let (_worktree, workspace) = worktree();
    let source = here();
    let mut config = child_calling("cmd.local");
    config.policy.allow_mutations = true;
    config.policy.roots = vec![Root::rw(&workspace), Root::ro(&source)];
    let command = json!({
        "argv": ["pwd"],
        "sandbox": { "rw": [&source], "network": false },
        "tool": tool_block("mutations", false),
    });
    let plan = json!({
        "budget": {"max_agent_calls": 1, "timeout_secs": 10},
        "agents": {"root": config},
        "commands": {"local": command}
    });
    let candidate = PipelineSpec::from_plan_value(plan, &[]);
    let handler = handler_with(
        "local",
        command,
        ShellExecutor::default()
            .with_sandbox(Some(Arc::new(BoundMountsFixture(workspace.clone())))),
    );
    let bound = handler
        .invoke(
            ToolInvocation {
                workspace: Some(&workspace),
                ..ToolInvocation::for_test_with_roots("c1", &config.policy.roots)
            },
            json!({}),
        )
        .await
        .expect("the effective mount has moved away from the read-only root");
    assert_eq!(printed_dir(&bound), workspace);
    let unbound = handler
        .invoke(
            ToolInvocation::for_test_with_roots("c1", &config.policy.roots),
            json!({}),
        )
        .await;
    assert_read_only_root_denial(&unbound);

    candidate.expect("plan validation cannot reject a mount that the worktree may move");
}
// End U11 grouped repair 1 test region
