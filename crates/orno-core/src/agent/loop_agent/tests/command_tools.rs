//! Commands offered to agents as `cmd.<name>` tools: the handler on its own,
//! then through the agent loop with its effect gate and parse-error path.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rstest::rstest;
use serde_json::{Value, json};
use tempfile::TempDir;

use super::helpers::{
    RecordingScriptedTransport, agent_with_tools, request, text_response, tool_calls_response,
};
use crate::agent::loop_agent::LoopAgent;
use crate::agent::{Agent, AgentRequest};
use crate::error::{AgentError, RecoverableKind, ToolError};
use crate::events::{Event, InMemorySink, Redactor, ToolDenialCode};
use crate::llm::OrnoChatMessage;
use crate::node::shell::ShellExecutor;
use crate::pipeline::{CommandSpec, OnParseError, Root};
use crate::sandbox::Bwrap;
use crate::tool::command::command_tool_handlers;
use crate::tool::{CommandToolHandler, ToolEffect, ToolHandler, ToolInvocation};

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
fn bwrap_or_skip(test: &str) -> Option<Arc<Bwrap>> {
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
    let commands: BTreeMap<String, CommandSpec> = [(name.to_string(), spec(command))].into();
    let tools = command_tool_handlers(&commands, shell).expect("literal commands build");
    let sink = Arc::new(InMemorySink::new());
    (agent_with_tools(transport, sink.clone(), tools), sink)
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

    let handlers = command_tool_handlers(&commands, &ShellExecutor::default())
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

#[cfg(unix)]
#[tokio::test]
async fn non_zero_exit_keeps_only_the_stderr_tail() {
    // 21 000 bytes of 3-byte `€` between the markers, so a raw 4 KiB byte cut lands mid-char.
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
    assert!(
        message.len() < 8 * 1024,
        "message is {} bytes",
        message.len()
    );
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
async fn sandboxed_command_without_bwrap_is_an_invocation_error() {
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

    expect_invocation_error(got, "cmd.touch");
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
async fn args_on_a_fixed_command_end_the_run_under_on_parse_error_fail() {
    let dir = tmp();
    let marker = dir.path().join("ran");
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "cmd_touch", json!({ "args": ["x"] }))]),
        text_response("never"),
    ]));
    let (agent, _) = fixed_touch_agent(&marker, transport);
    let mut req = loop_request("cmd.touch");
    req.policy.allow_mutations = true;
    req.policy.on_parse_error = OnParseError::Fail;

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
async fn args_on_a_fixed_command_are_fed_back_under_retry_once() {
    let dir = tmp();
    let marker = dir.path().join("ran");
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "cmd_touch", json!({ "args": ["x"] }))]),
        text_response("dropping the args"),
    ]));
    let (agent, _) = fixed_touch_agent(&marker, transport.clone());
    let mut req = loop_request("cmd.touch");
    req.policy.allow_mutations = true;
    req.policy.on_parse_error = OnParseError::RetryOnce;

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
