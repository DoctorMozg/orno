//! Starting a run: its options, its secrets and what is refused.

use super::*;

/// True when some stderr line names `option` together with the bare `value` token.
fn names_option_and_value(stderr: &str, option: &str, value: &str) -> bool {
    stderr.lines().any(|line| {
        line.contains(option)
            && line
                .split(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '.')
                .any(|token| token == value)
    })
}

#[test]
fn sdk_v1_parser_refuses_custom_kinds() {
    for kind in ["custom", "custom/fixture"] {
        let call = json!({
            "type": "call", "id": 41, "kind": kind, "name": "fixture", "payload": {}
        });
        let output = assert_cmd::Command::from_std(sdk_command())
            .timeout(Duration::from_secs(5))
            .write_stdin(format!("{call}\n"))
            .output()
            .expect("run SDK worker");
        let stdout = String::from_utf8(output.stdout).expect("UTF-8 SDK stdout");
        let stderr = String::from_utf8(output.stderr).expect("UTF-8 SDK stderr");
        assert_eq!(output.status.code(), Some(1), "{kind}: {stderr}");

        let mut lines = stdout.lines();
        let ready: Value = serde_json::from_str(lines.next().expect("SDK ready frame"))
            .expect("SDK ready frame JSON");
        assert_eq!(ready["type"], "ready");
        let refused: Value = serde_json::from_str(lines.next().expect("SDK refused frame"))
            .expect("SDK refused frame JSON");
        assert_eq!(refused["type"], "refused", "{refused}");
        assert_eq!(refused["kind"], "invalid_options", "{refused}");
        let message = refused["message"].as_str().expect("refusal message");
        assert!(
            message.contains("invalid SDK run request")
                && message.contains("call")
                && message.contains("kind")
                && !message.contains(kind),
            "{refused}"
        );
        assert!(lines.next().is_none(), "{kind}: {stdout}");
        assert!(stderr.contains("invalid SDK run request"), "{stderr}");
        assert!(
            stderr.contains("call") && stderr.contains("kind") && !stderr.contains(kind),
            "{stderr}"
        );
    }
}

#[test]
fn drives_orno_from_callbacks_without_a_pipeline_file() {
    let mut child = sdk();
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("SDK stdout"));

    let ready = read_message(&mut stdout);
    assert_eq!(ready["type"], "ready");
    assert!(ready["run_id"].is_string());
    send(
        &mut stdin,
        &json!({
            "type": "start",
            "plan": {
                "budget": {"max_agent_calls": 1, "timeout_secs": 10},
                "commands": {"git": {"argv": ["git", "--version"]}}
            },
            "env": {},
            "secrets": {}
        }),
    );
    assert_eq!(read_message(&mut stdout)["type"], "started");

    send(
        &mut stdin,
        &json!({
            "type": "call",
            "id": 1,
            "kind": "cmd",
            "name": "git",
            "payload": {"args": []},
            "label": "Check git"
        }),
    );
    let mut events = Vec::new();
    let reply = read_past_events(&mut stdout, &mut events);
    assert_eq!(reply["type"], "reply");
    assert_eq!(reply["id"], 1);
    assert_eq!(reply["ok"], true);
    assert_eq!(reply["value"]["ok"], true);
    let version = reply["value"]["stdout"].as_str().expect("git output");
    assert!(version.starts_with("git version"), "{version}");

    send(
        &mut stdin,
        &json!({"type": "finish", "output": {"ran": true}}),
    );
    let final_message = read_past_events(&mut stdout, &mut events);
    assert_eq!(final_message["type"], "finished");
    assert_eq!(final_message["ok"], true);
    assert!(final_message.get("output").is_none());
    assert!(events.iter().any(|event| event["node_id"] == "git#1"));
    assert_eq!(events.first().expect("start event")["type"], "run_started");
    let run_finished = events.last().expect("finish event");
    assert_eq!(run_finished["type"], "run_finished");
    assert_eq!(run_finished["output"], json!({"ran": true}));
    assert!(child.wait().expect("wait for Orno").success());
}

#[test]
fn budget_expires_while_the_external_callback_has_not_settled() {
    let mut child = sdk();
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("SDK stdout"));
    assert_eq!(read_message(&mut stdout)["type"], "ready");
    send(
        &mut stdin,
        &json!({
            "type": "start",
            "plan": {"budget": {"max_agent_calls": 1, "timeout_secs": 1}},
            "env": {},
            "secrets": {}
        }),
    );
    assert_eq!(read_message(&mut stdout)["type"], "started");
    let final_message = read_past_events(&mut stdout, &mut Vec::new());
    assert_eq!(final_message["type"], "finished");
    assert_eq!(final_message["ok"], false);
    assert!(
        final_message["error"]
            .as_str()
            .expect("budget error")
            .contains("wall_clock"),
        "{final_message}"
    );
    assert!(!child.wait().expect("wait while stdin is open").success());
    drop(stdin);
}

struct BoundedChild {
    child: Child,
    exited: bool,
}

impl BoundedChild {
    fn wait_bounded(&mut self, bound: Duration) -> std::process::ExitStatus {
        let deadline = Instant::now() + bound;
        loop {
            if let Some(status) = self.child.try_wait().expect("poll Orno exit") {
                self.exited = true;
                return status;
            }
            if Instant::now() >= deadline {
                drop(self.child.kill());
                reap_bounded(&mut self.child, Duration::from_secs(2));
                self.exited = true;
                panic!("Orno worker did not exit within {bound:?}");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

fn reap_bounded(child: &mut Child, bound: Duration) {
    let deadline = Instant::now() + bound;
    while Instant::now() < deadline {
        if matches!(child.try_wait(), Ok(Some(_))) {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

impl Drop for BoundedChild {
    fn drop(&mut self) {
        if !self.exited {
            drop(self.child.kill());
            reap_bounded(&mut self.child, Duration::from_secs(2));
        }
    }
}

#[test]
fn refuses_an_invalid_plan_before_starting_the_callback() {
    let mut child = sdk();
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let frames = Frames::read(BufReader::new(child.stdout.take().expect("SDK stdout")));
    let mut guard = BoundedChild {
        child,
        exited: false,
    };
    let deadline = Instant::now() + FRAME_WAIT;
    assert_eq!(
        frames.next_until(deadline).expect("SDK ready frame")["type"],
        "ready"
    );
    send(
        &mut stdin,
        &json!({"type": "start", "plan": {"spelling_error": true}, "env": {}, "secrets": {}}),
    );
    let refused = frames.next_until(deadline).expect("SDK refused frame");
    assert_eq!(refused["type"], "refused", "{refused}");
    assert_eq!(refused["kind"], "plan_invalid", "{refused}");
    assert!(
        !refused["message"]
            .as_str()
            .expect("refusal message")
            .is_empty(),
        "{refused}"
    );
    assert_eq!(
        frames.next_until(deadline),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected),
        "expected stdout EOF after refusal while stdin stays open"
    );
    assert!(!guard.wait_bounded(FRAME_WAIT).success());
    drop(stdin);
}

#[test]
fn sdk_redacts_declared_secret_values_from_plan_setup_errors() {
    let canary = "fixture-sdk-secret-scheme";
    let mut plan = small_budget();
    plan["mcp_servers"]["fixture"] = json!({
        "transport": "http",
        "url": format!("{canary}://example.invalid"),
    });
    let start = start_frame(&plan, &json!({"SDK_TEST_TOKEN": canary}));
    let output = assert_cmd::Command::from_std(sdk_command())
        .timeout(Duration::from_secs(5))
        .write_stdin(format!("{start}\n"))
        .output()
        .expect("run SDK worker");
    assert_eq!(output.status.code(), Some(1), "worker refused the setup");

    let stdout = String::from_utf8(output.stdout).expect("UTF-8 SDK stdout");
    let mut lines = stdout.lines();
    let ready: Value =
        serde_json::from_str(lines.next().expect("SDK ready frame")).expect("SDK ready frame JSON");
    assert_eq!(ready["type"], "ready");
    let refused: Value = serde_json::from_str(lines.next().expect("SDK refused frame"))
        .expect("SDK refused frame JSON");
    assert_eq!(refused["type"], "refused", "{refused}");
    assert_eq!(refused["kind"], "plan_invalid", "{refused}");
    let message = refused["message"].as_str().expect("refusal message");
    assert!(
        !message.is_empty() && !message.contains(canary),
        "SDK refusal must be non-empty and redacted: {refused}"
    );
    assert!(
        lines.next().is_none(),
        "setup failed before the run started"
    );
    let stderr = String::from_utf8(output.stderr).expect("UTF-8 SDK stderr");
    assert!(
        !stderr.contains(canary),
        "SDK startup diagnostics exposed a declared secret value"
    );
    assert!(stderr.contains("validating the SDK pipeline plan"));
    assert!(stderr.contains("url scheme"));
    assert!(stderr.contains("use https or http://localhost"));
}

#[test]
fn sdk_masks_auth_metadata_and_prefix_in_post_resolution_setup_errors() {
    let mut plan = small_budget();
    plan["mcp_servers"]["fixture"] = json!({
        "transport": "http",
        "url": "https://mcp.example.invalid/rpc",
        "auth": { "kind": "oauth_client_secret", "client_id": "fixture-sdk-client-id",
                  "client_secret": { "$secret": "SDK_TEST_TOKEN", "prefix": "fixture-sdk-prefix" } }
    });
    plan["git"] = json!({
        "repo": "missing-fixture-sdk-client-id-fixture-sdk-prefix-fixture-sdk-token",
        "max_worktrees": 1,
        "merge_into": []
    });
    let refusal = refused_start(&start_frame(
        &plan,
        &json!({"SDK_TEST_TOKEN": "fixture-sdk-token"}),
    ));
    assert!(
        refusal.stderr.contains("the run needs a git repository"),
        "{}",
        refusal.stderr
    );
    for marker in [
        "fixture-sdk-client-id",
        "fixture-sdk-prefix",
        "fixture-sdk-token",
    ] {
        assert!(!refusal.stderr.contains(marker), "SDK setup emits {marker}");
    }
}

#[test]
fn ready_announces_the_worker_version_and_protocol() {
    let mut child = sdk();
    let stdin = child.stdin.take().expect("SDK stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("SDK stdout"));

    let ready = read_message(&mut stdout);

    assert_eq!(ready["type"], "ready");
    assert_eq!(ready["version"], env!("CARGO_PKG_VERSION"), "{ready}");
    assert_eq!(ready["protocol"], 1, "{ready}");
    assert_eq!(
        ready["capabilities"],
        json!(["cancel", "deltas", "hooks", "tape"]),
        "{ready}"
    );
    drop(stdin);
    child.wait().expect("wait for Orno");
}

#[test]
fn an_out_of_range_run_option_is_refused_before_the_callback() {
    let mut start = start_frame(&small_budget(), &json!({}));
    start["max_parallel"] = json!(0);

    let refusal = refused_start(&start);

    assert!(
        names_option_and_value(&refusal.stderr, "max_parallel", "0"),
        "the error must name max_parallel and 0: {}",
        refusal.stderr
    );
}

#[test]
fn a_failed_callback_reports_its_stack_tail_redacted() {
    let canary = "sdk-stack-canary-5b2f";
    let mut child = sdk();
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("SDK stdout"));
    assert_eq!(read_message(&mut stdout)["type"], "ready");
    send(
        &mut stdin,
        &start_frame(&small_budget(), &json!({"API_TOKEN": canary})),
    );
    assert_eq!(read_message(&mut stdout)["type"], "started");

    let stack = format!(
        "Traceback (most recent call last):\n  File \"pipeline.py\", line 12, in explode\n    \
         raise ValueError(token)\nValueError: bad input {canary}"
    );
    send(
        &mut stdin,
        &json!({"type": "fail", "message": "bad input", "error_type": "ValueError", "stack": stack}),
    );
    let mut events = Vec::new();
    let finished = read_past_events(&mut stdout, &mut events);

    assert_eq!(finished["type"], "finished");
    assert_eq!(finished["ok"], false);
    let run_finished = events.last().expect("run_finished event");
    assert_eq!(run_finished["type"], "run_finished");
    let error = &run_finished["error"];
    assert_eq!(error["kind"], "exception", "{error}");
    let tail = error["stack_tail"].as_str().expect("stack_tail");
    assert!(tail.contains("in explode"), "{error}");
    assert!(!tail.contains(canary), "{error}");
    assert!(!finished.to_string().contains(canary), "{finished}");
    drop(stdin);
    child.wait().expect("wait for Orno");
}

#[cfg(unix)]
#[test]
fn secrets_arrive_by_value_and_stay_out_of_every_frame() {
    let canary = "sdk-secret-by-value-6d1e";
    let mut child = sdk_command()
        .env_remove("API_TOKEN")
        .spawn()
        .expect("launch Orno");
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("SDK stdout"));
    assert_eq!(read_message(&mut stdout)["type"], "ready");
    let plan = json!({
        "budget": {"max_agent_calls": 1, "timeout_secs": 10},
        "commands": {"measure": {
            "argv": ["sh", "-c", "printf %s \"$API_TOKEN\" | wc -c"],
            "env": {"API_TOKEN": {"$secret": "API_TOKEN"}}
        }}
    });
    send(
        &mut stdin,
        &start_frame(&plan, &json!({"API_TOKEN": canary})),
    );
    assert_eq!(read_message(&mut stdout)["type"], "started");

    send(
        &mut stdin,
        &json!({"type": "call", "id": 1, "kind": "cmd", "name": "measure", "payload": {"args": []}}),
    );
    let mut events = Vec::new();
    let reply = read_past_events(&mut stdout, &mut events);
    send(&mut stdin, &json!({"type": "finish", "output": canary}));
    let finished = read_past_events(&mut stdout, &mut events);

    assert_eq!(reply["ok"], true, "{reply}");
    let measured = reply["value"]["stdout"].as_str().expect("command stdout");
    assert_eq!(measured.trim(), canary.len().to_string(), "{reply}");
    assert_eq!(finished["ok"], true, "{finished}");
    for frame in events.iter().chain([&reply, &finished]) {
        assert!(!frame.to_string().contains(canary), "{frame}");
    }
    drop(stdin);
    assert!(child.wait().expect("wait for Orno").success());
}

#[test]
fn invalid_secret_names_are_refused_without_echoing_keys_or_values() {
    for (secrets, markers) in [
        (
            json!({"": "canary-empty-1"}),
            ["canary-empty-1", "canary-equals-2"],
        ),
        (
            json!({"API=TOKEN": "canary-equals-2"}),
            ["API=TOKEN", "canary-equals-2"],
        ),
    ] {
        let output = raw_sdk_input(&[start_frame(&small_budget(), &secrets)]);
        assert_sdk_decode_refusal(&output, "start", "secrets", markers);
    }
}

#[test]
fn malformed_secrets_are_refused_without_echoing_map_entries() {
    for (secrets, markers) in [
        (
            json!({"API_TOKEN": 271_828_182_845_u64}),
            ["API_TOKEN", "271828182845"],
        ),
        (
            json!({"API_TOKEN": {"nested": "canary-object-3"}}),
            ["API_TOKEN", "canary-object-3"],
        ),
    ] {
        let output = raw_sdk_input(&[start_frame(&small_budget(), &secrets)]);
        assert_sdk_decode_refusal(&output, "start", "secrets", markers);
    }
}

#[test]
fn a_secret_cannot_also_appear_in_env() {
    let value = "canary-in-env-4";
    let mut start = start_frame(&small_budget(), &json!({"API_TOKEN": value}));
    start["env"] = json!({"API_TOKEN":"plain"});
    let refusal = refused_start(&start);
    assert!(
        refusal.stderr.contains("cannot also appear in env"),
        "{}",
        refusal.stderr
    );
    assert!(!refusal.stderr.contains(value), "{}", refusal.stderr);
    assert!(
        refusal
            .frames
            .iter()
            .all(|frame| !frame.to_string().contains(value))
    );
}

#[test]
fn a_secrets_list_or_string_is_refused() {
    // 3.0 sends values, so the 2.x names list must not start a run.
    for secrets in [json!(["API_TOKEN"]), json!("API_TOKEN")] {
        let refusal = refused_start(&start_frame(&small_budget(), &secrets));
        let [refused] = refusal.frames.as_slice() else {
            panic!("expected one refusal: {:?}", refusal.frames);
        };
        assert_eq!(refused["kind"], "invalid_options", "{refused}");
        let message = refused["message"].as_str().expect("refusal message");
        assert!(message.contains("start frame"), "{message}");
    }
}

/// The `output_excerpt` of the one `Read` call an agent makes on a 6.8 KB file.
fn read_excerpt(excerpt_bytes: Option<u64>) -> String {
    require_test_transport();
    let dir = tempfile::tempdir().expect("fixture directory");
    let big = dir.path().join("big.txt");
    std::fs::write(&big, "0123456789abcdef\n".repeat(400)).expect("write big file");
    let tape = dir.path().join("responses.json");
    let replies = json!([
        {"content": "", "finish_reason": "tool_calls", "tool_calls": [
            {"call_id": "c1", "fn_name": "Read", "fn_arguments": {"path": big}}
        ]},
        {"content": "done", "finish_reason": "stop"}
    ]);
    std::fs::write(&tape, replies.to_string()).expect("write scripted replies");
    let mut child = sdk_command()
        .current_dir(dir.path())
        .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", &tape)
        .spawn()
        .expect("launch Orno");
    let mut stdin = child.stdin.take().expect("SDK stdin");
    let mut stdout = BufReader::new(child.stdout.take().expect("SDK stdout"));
    assert_eq!(read_message(&mut stdout)["type"], "ready");
    let plan = json!({
        "budget": {"max_agent_calls": 1, "timeout_secs": 20},
        "agents": {"reader": {
            "model": "m", "provider": "openai", "allowed_tools": ["Read"],
            "policy": {"max_iterations": 2, "max_total_tokens": 100_000,
                "max_tool_calls": 1, "max_subagent_depth": 0,
                "allow_mutations": false, "allow_network": false,
                "max_parse_retries": 0, "roots": [dir.path()]}
        }}
    });
    let mut start = start_frame(&plan, &json!({}));
    if let Some(bytes) = excerpt_bytes {
        start["excerpt_bytes"] = json!(bytes);
    }
    send(&mut stdin, &start);
    assert_eq!(read_message(&mut stdout)["type"], "started");
    send(
        &mut stdin,
        &json!({"type": "call", "id": 1, "kind": "agent", "name": "reader",
            "payload": {"prompt": "read big.txt"}}),
    );
    let mut events = Vec::new();
    let reply = read_past_events(&mut stdout, &mut events);
    assert_eq!(reply["ok"], true, "{reply}");
    send(&mut stdin, &json!({"type": "finish"}));
    read_past_events(&mut stdout, &mut events);
    drop(stdin);
    child.wait().expect("wait for Orno");
    events
        .iter()
        .find(|event| event["type"] == "tool_call_recorded")
        .and_then(|event| event["output_excerpt"].as_str())
        .expect("the Read call was recorded")
        .to_string()
}

#[test]
fn excerpt_bytes_widens_the_recorded_tool_excerpt() {
    let default = read_excerpt(None);
    let widened = read_excerpt(Some(8192));

    assert!(
        default.len() < 2300,
        "default cap is 2 KB: {}",
        default.len()
    );
    assert!(
        widened.len() > 2048,
        "excerpt_bytes=8192: {}",
        widened.len()
    );
    assert!(widened.len() <= 8192 + 64, "{}", widened.len());
}
