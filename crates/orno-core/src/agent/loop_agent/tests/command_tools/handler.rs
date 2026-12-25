//! Command tools called directly: arguments, exit codes, timeouts and output.

use super::*;

fn expect_invocation_error(result: Result<String, ToolError>, tool: &str) {
    match result {
        Err(ToolError::Invocation { name, .. }) => assert_eq!(name, tool),
        other => panic!("expected an invocation error, got {other:?}"),
    }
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
#[rstest]
#[case::no_caller_deadline(None)]
#[case::later_caller_deadline(Some(Duration::from_mins(1)))]
#[tokio::test]
async fn command_timeout_is_a_recoverable_timeout(#[case] caller_left: Option<Duration>) {
    let h = handler(
        "slow",
        json!({ "argv": ["sleep", "10"], "timeout_secs": 1, "tool": tool_block("mutations", false) }),
    );
    let started = Instant::now();

    let got = h
        .invoke(
            ToolInvocation {
                deadline: caller_left.map(|left| started + left),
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
