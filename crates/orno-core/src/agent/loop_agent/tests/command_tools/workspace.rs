//! Command tools of an agent bound to a worktree.

use super::*;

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
        ShellExecutor::default().with_sandbox(Some(bwrap())),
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
        ShellExecutor::default().with_sandbox(Some(bwrap())),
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
        ShellExecutor::default().with_sandbox(Some(bwrap())),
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
