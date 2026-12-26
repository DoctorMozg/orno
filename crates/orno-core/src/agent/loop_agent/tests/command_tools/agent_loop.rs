//! Command tools called by an agent.

use super::*;

#[cfg(all(feature = "sandbox", target_os = "linux"))]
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

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[tokio::test]
async fn agent_reads_git_log_through_a_sandboxed_read_only_command_tool() {
    const SUBJECT: &str = "command-tools-subject-5d2e9a";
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
        &ShellExecutor::default().with_sandbox(Some(bwrap())),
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
