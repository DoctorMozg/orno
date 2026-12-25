//! Tool calls checked before they have an effect.

use super::*;

#[test]
#[cfg(unix)]
fn privacy_blocks_a_matched_unknown_tool_name_before_dispatch() {
    const UNKNOWN_NAME: &str = "unknown_u8_private_73106";
    for protect in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["Bash"]);
        if protect {
            plan["middleware"]["pii"] = json!({"recognizers":[{
                "id":"private_tool_name","kind":"regex",
                "pattern":format!("^{UNKNOWN_NAME}$"),"action":"redact"
            }]});
        }
        let marker = dir.path().join("unexpected-effect");
        let args = marker_command(&marker);
        let mut reply = tool("unknown-call", UNKNOWN_NAME, &args);
        reply["choices"][0]["message"]["tool_calls"]
            .as_array_mut()
            .unwrap()
            .push(tool_call("allowed-call", "Bash", &args));

        let result = run(upstream, &plan, vec![reply], dir.path());
        assert!(!result.status.success());
        assert_eq!(result.requests.len(), 1);
        assert_eq!(result.requests[0]["tools"][0]["function"]["name"], "Bash");
        assert!(!marker.exists());
        assert!(result.events("tool_call_recorded").is_empty());
        assert_eq!(result.events("tool_denied").len(), usize::from(!protect));
        assert_unknown_tool_failure(&result, UNKNOWN_NAME, protect);
        if !protect {
            let upstream = Upstream::start();
            plan["agents"]["a"]["base_url"] = json!(upstream.url);
            let allowed = run(
                upstream,
                &plan,
                vec![tool("allowed-call", "Bash", &args), text("done", 4, 2)],
                dir.path(),
            );
            allowed.require_success();
            assert!(
                marker.is_file(),
                "the allowed call performs the fixture effect"
            );
        }
    }
}

#[cfg(unix)]
fn assert_unknown_tool_failure(result: &Run, name: &str, protect: bool) {
    let finished = result.events("run_finished");
    assert_eq!(finished[0]["ok"], false);
    assert_eq!(finished[0]["error"]["kind"], "exception");
    assert!(result.stderr.contains("run failed:"));
    assert!(
        result
            .stderr
            .contains("built client for overridden endpoint")
    );

    if protect {
        result.require_privacy_failure();
        result.excludes(&[name]);
    } else {
        let failure = &result.events("node_finished")[0]["failure"];
        assert_eq!(failure["kind"], "tool_denied");
        assert_eq!(failure["tool_name"], name);
        assert_eq!(failure["reason_code"], "not_listed");
        let reason = format!("tool `{name}` was denied");
        assert!(
            finished[0]["error"]["message"]
                .as_str()
                .unwrap()
                .contains(&reason)
        );
        assert!(result.stderr.contains(&reason));
    }
}

#[test]
#[cfg(unix)]
fn privacy_refuses_unsafe_executable_arg_before_child_effect() {
    const RAW: &str = "mutation@example.test";
    for (protect, payload) in [(false, RAW), (true, "clean"), (true, RAW)] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["Bash"]);
        if protect {
            plan["middleware"]["pii"] = email_pii();
        }
        let command = format!("printf '%s\\n' '{payload}' > effect-marker");
        let result = run(
            upstream,
            &plan,
            vec![
                tool("unsafe", "Bash", &json!({"command":command})),
                text("done", 4, 2),
            ],
            dir.path(),
        );
        let marker = dir.path().join("effect-marker");
        if protect && payload == RAW {
            assert!(!marker.exists());
            assert_eq!(result.requests.len(), 1);
            assert!(result.events("tool_call_recorded").is_empty());
            assert!(!result.stderr.contains("invoking shell command"));
            result.require_privacy_failure();
            result.excludes(&[RAW]);
        } else {
            result.require_success();
            assert_eq!(result.requests.len(), 2);
            assert_eq!(
                std::fs::read_to_string(marker).unwrap(),
                format!("{payload}\n")
            );
            assert!(tool_result(&result.requests[1], "unsafe").contains("exit_code: 0"));
        }
    }
}

#[test]
#[cfg(unix)]
fn privacy_refuses_a_matched_bash_cwd_before_child_effect() {
    const RAW: &str = "private-bash-cwd@example.test";
    for (protect, cwd) in [(false, RAW), (true, "clean-cwd"), (true, RAW)] {
        let dir = tempfile::tempdir().unwrap();
        for target in [RAW, "clean-cwd", "[REDACTED:EMAIL]"] {
            std::fs::create_dir(dir.path().join(target)).unwrap();
        }
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["Bash"]);
        plan["agents"]["a"]["policy"]["roots"] = json!([dir.path()]);
        plan["agents"]["a"]["policy"]["unconfined_shell"] = json!(true);
        if protect {
            plan["middleware"]["pii"] = email_pii();
        }
        let result = run(
            upstream,
            &plan,
            vec![
                tool(
                    "private-cwd",
                    "Bash",
                    &json!({"command":": > effect-marker","cwd":cwd}),
                ),
                text("done", 4, 2),
            ],
            dir.path(),
        );
        if protect && cwd == RAW {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1);
            assert!(result.events("tool_call_recorded").is_empty());
            assert!(!result.stderr.contains("invoking shell command"));
            for target in ["", RAW, "clean-cwd", "[REDACTED:EMAIL]"] {
                assert!(!dir.path().join(target).join("effect-marker").exists());
            }
            result.excludes(&[RAW]);
        } else {
            result.require_success();
            assert_eq!(result.requests.len(), 2);
            assert!(dir.path().join(cwd).join("effect-marker").is_file());
            assert!(tool_result(&result.requests[1], "private-cwd").contains("exit_code: 0"));
        }
    }
}

#[test]
#[cfg(unix)]
fn privacy_refuses_a_matched_inherited_bash_cwd_before_launch() {
    const PRIVATE_DIR: &str = "inherited-cwd@example.test";
    let tmp = tempfile::tempdir().unwrap();
    for protect in [false, true] {
        let cwd = tmp
            .path()
            .join(if protect { "protected" } else { "disabled" })
            .join(PRIVATE_DIR);
        std::fs::create_dir_all(&cwd).unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["Bash"]);
        if protect {
            plan["middleware"]["pii"] = email_pii();
        }
        let result = run_with_options(
            upstream,
            &plan,
            vec![
                tool(
                    "inherited-dir",
                    "Bash",
                    &json!({"command":": > effect-marker"}),
                ),
                text("done", 4, 2),
            ],
            &cwd,
            RunOptions {
                script_dir: Some(tmp.path()),
                ..RunOptions::default()
            },
        );
        if protect {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1);
            assert!(!cwd.join("effect-marker").exists());
            result.excludes(&[PRIVATE_DIR]);
        } else {
            result.require_success();
            assert_eq!(result.requests.len(), 2);
            assert!(cwd.join("effect-marker").is_file());
        }
    }
}

#[test]
#[cfg(unix)]
fn privacy_checks_bash_default_root_after_resolving_it() {
    const PRIVATE_DIR: &str = "root-target@example.test";
    let tmp = tempfile::tempdir().unwrap();
    let target = tmp.path().join(PRIVATE_DIR);
    std::fs::create_dir(&target).unwrap();
    let alias = tmp.path().join("ordinary-root");
    std::os::unix::fs::symlink(&target, &alias).unwrap();
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &["Bash"]);
    plan["agents"]["a"]["policy"]["roots"] = json!([alias]);
    plan["agents"]["a"]["policy"]["unconfined_shell"] = json!(true);
    plan["middleware"]["pii"] = email_pii();
    let result = run(
        upstream,
        &plan,
        vec![
            tool(
                "default-root",
                "Bash",
                &json!({"command":": > effect-marker"}),
            ),
            text("done", 4, 2),
        ],
        tmp.path(),
    );
    result.require_privacy_failure();
    assert_eq!(result.requests.len(), 1);
    assert!(!target.join("effect-marker").exists());
    result.excludes(&[PRIVATE_DIR]);
}

#[cfg(unix)]
fn schema_rewrite_fixture(dir: &Path, privacy: bool, omit_tool: bool) -> Run {
    let upstream = Upstream::start();
    let mut plan = mcp_plan(&upstream.url, dir, "pattern");
    if privacy {
        plan["agents"]["a"]["middleware"]["pii"] = email_pii();
    }
    if omit_tool {
        plan["middleware"]["context_budget"] =
            json!({"window_tokens":1500,"completion_reserve":45,"tools":[]});
    }
    run(
        upstream,
        &plan,
        vec![
            tool(
                "schema-mutation",
                "mcp_fake_echo",
                &json!({"message":"must-match@example.test"}),
            ),
            text("done", 4, 2),
        ],
        dir,
    )
}

#[test]
#[cfg(unix)]
fn external_args_must_still_satisfy_schema_after_privacy_transform() {
    let legacy_dir = tempfile::tempdir().unwrap();
    let legacy = schema_rewrite_fixture(legacy_dir.path(), false, false);
    legacy.require_success();
    let raw = std::fs::read_to_string(legacy_dir.path().join("mcp.jsonl")).unwrap();
    let args: Value = serde_json::from_str(raw.trim_end()).unwrap();
    assert_eq!(args["message"], "must-match@example.test");
    assert_eq!(legacy.events("mcp_tool_call_completed")[0]["ok"], true);

    let dir = tempfile::tempdir().unwrap();
    let result = schema_rewrite_fixture(dir.path(), true, false);
    assert_eq!(result.requests.len(), 1);
    assert_eq!(
        result.requests[0]["tools"][0]["function"]["parameters"]["properties"]["message"]["pattern"],
        "@"
    );
    assert!(!dir.path().join("mcp.jsonl").exists());
    result.require_privacy_failure();
    result.excludes(&["must-match@example.test"]);

    let control_dir = tempfile::tempdir().unwrap();
    let authorized = schema_rewrite_fixture(control_dir.path(), false, true);
    authorized.require_success();
    assert_eq!(authorized.requests.len(), 2);
    let omitted_dir = tempfile::tempdir().unwrap();
    let refused = schema_rewrite_fixture(omitted_dir.path(), true, true);
    for result in [&authorized, &refused] {
        assert!(
            result.requests[0]
                .get("tools")
                .is_none_or(|tools| tools.as_array().unwrap().is_empty())
        );
    }
    let raw = std::fs::read_to_string(control_dir.path().join("mcp.jsonl")).unwrap();
    assert_eq!(serde_json::from_str::<Value>(raw.trim_end()).unwrap(), args);
    assert_eq!(authorized.events("mcp_tool_call_completed")[0]["ok"], true);
    refused.require_privacy_failure();
    assert_eq!(refused.requests.len(), 1);
    assert!(!omitted_dir.path().join("mcp.jsonl").exists());
    assert!(refused.events("mcp_tool_call_sent").is_empty());
    assert!(refused.events("mcp_tool_call_completed").is_empty());
    assert!(refused.events("tool_call_recorded").is_empty());
    refused.excludes(&["must-match@example.test"]);
}

#[test]
#[cfg(unix)]
fn mcp_refuses_a_schema_valid_privacy_mutation_of_a_nested_destination() {
    const CANARY: &str = "NESTED_DESTINATION_CANARY";
    // A permitted literal avoids DNS and reaches the mock stdio server,
    // which records the URL without connecting to it.
    const FIXTURE_URL: &str = "https://[2600::42]/echo";
    for (protect, sensitive, deny_domain) in [
        (false, true, false),
        (true, false, false),
        (true, true, false),
        (true, false, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = mcp_plan(&upstream.url, dir.path(), "nested_target");
        if protect {
            plan["middleware"]["pii"] = json!({"recognizers":[{
                "id":"nested_destination","kind":"regex","pattern":CANARY,"action":"redact"
            }]});
        }
        if deny_domain {
            plan["agents"]["a"]["policy"]["blocked_domains"] = json!(["[2600::42]"]);
        }
        let endpoint = if sensitive {
            format!("{FIXTURE_URL}?synthetic={CANARY}")
        } else {
            FIXTURE_URL.to_owned()
        };
        let args =
            json!({"message":"keep this message","route":{"targets":[{"endpoint":endpoint}]}});
        let result = run(
            upstream,
            &plan,
            vec![
                tool("nested-destination", "mcp_fake_echo", &args),
                text("done", 4, 2),
            ],
            dir.path(),
        );
        let schema = &result.requests[0]["tools"][0]["function"]["parameters"];
        assert_eq!(
            schema["properties"]["route"]["properties"]["targets"]["items"]["properties"]["endpoint"],
            json!({"type":"string"})
        );
        let received = dir.path().join("mcp.jsonl");
        if protect && sensitive {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1);
            assert!(result.events("mcp_tool_call_sent").is_empty());
            assert!(result.events("mcp_tool_call_completed").is_empty());
            assert!(result.events("tool_call_recorded").is_empty());
            assert!(!received.exists());
            result.excludes(&[FIXTURE_URL, CANARY]);
        } else if deny_domain {
            assert_mcp_destination_domain_denied(&result, &received);
        } else {
            result.require_success();
            assert_eq!(result.requests.len(), 2);
            let recorded: Value =
                serde_json::from_str(&std::fs::read_to_string(received).unwrap()).unwrap();
            assert_eq!(recorded, args);
            assert_eq!(result.events("mcp_tool_call_completed")[0]["ok"], true);
        }
    }
}

#[cfg(unix)]
fn assert_mcp_destination_domain_denied(result: &Run, received: &Path) {
    result.require_success();
    assert_eq!(result.requests.len(), 2);
    assert!(!received.exists());
    assert!(result.events("mcp_tool_call_sent").is_empty());
    assert!(result.events("mcp_tool_call_completed").is_empty());
    let [denied]: [&Value; 1] = result.events("tool_denied").try_into().unwrap();
    assert_eq!(denied["tool_name"], "mcp.fake.echo");
    assert_eq!(denied["reason"], "blocked_domains contains `[2600::42]`");
    assert_eq!(
        tool_result(&result.requests[1], "nested-destination"),
        "denied: tool `mcp.fake.echo` blocked by blocked_domains contains `[2600::42]`"
    );
}

#[test]
#[cfg(unix)]
fn mcp_refuses_a_provider_call_id_matched_by_active_privacy() {
    const CALL_ID: &str = "call_u8_private_68104";
    let args = json!({"message":"keep this message"});
    for protect in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = mcp_plan(&upstream.url, dir.path(), "success");
        if protect {
            plan["agents"]["a"]["middleware"]["pii"] = json!({"recognizers":[{
                "id":"private_call_id","kind":"regex",
                "pattern":"^call_u8_private_[0-9]+$","action":"redact"
            }]});
        }
        let result = run(
            upstream,
            &plan,
            vec![tool(CALL_ID, "mcp_fake_echo", &args), text("done", 4, 2)],
            dir.path(),
        );
        let received = dir.path().join("mcp.jsonl");
        let sent = result.events("mcp_tool_call_sent");
        let completed = result.events("mcp_tool_call_completed");
        let recorded = result.events("tool_call_recorded");
        if protect {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1);
            assert!(!received.exists());
            assert!(sent.is_empty() && completed.is_empty() && recorded.is_empty());
            result.excludes(&[CALL_ID]);
        } else {
            result.require_success();
            assert_eq!(result.requests.len(), 2);
            let invocation: Value =
                serde_json::from_str(&std::fs::read_to_string(received).unwrap()).unwrap();
            assert_eq!(invocation, args);
            assert_eq!(sent[0]["call_id"], CALL_ID);
            assert_eq!(completed[0]["call_id"], CALL_ID);
            assert_eq!(completed[0]["ok"], true);
            assert_eq!(recorded[0]["call_id"], CALL_ID);
            assert_eq!(
                tool_history_wire_order(&result.requests[1]),
                [("call", CALL_ID), ("result", CALL_ID)]
            );
        }
    }
}

#[test]
#[cfg(unix)]
fn mcp_field_rule_redacts_or_blocks_plain_arguments_before_invocation() {
    const CANARY: &str = "PRIVATE FIXTURE FIELD VALUE";
    let args = json!({
        "message":"retain this message",
        "details":{"private_id":CANARY,"label":"keep"}
    });
    for action in [None, Some("redact"), Some("block")] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = mcp_plan(&upstream.url, dir.path(), "success");
        if let Some(action) = action {
            plan["middleware"]["pii"] = json!({"fields":[{
                "id":"private_id","pointer":"/details/private_id","action":action
            }]});
        }
        let result = run(
            upstream,
            &plan,
            vec![
                tool("field-rule", "mcp_fake_echo", &args),
                text("done", 4, 2),
            ],
            dir.path(),
        );
        let received_args = dir.path().join("mcp.jsonl");
        if action == Some("block") {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1);
            assert!(!received_args.exists());
            assert!(result.events("mcp_tool_call_sent").is_empty());
        } else {
            result.require_success();
            assert_eq!(result.requests.len(), 2);
            let received = std::fs::read_to_string(received_args).unwrap();
            let received: Value = serde_json::from_str(received.trim_end()).unwrap();
            let mut expected = args.clone();
            if action == Some("redact") {
                expected["details"]["private_id"] = json!("[REDACTED:FIELD]");
            }
            assert_eq!(received, expected);
        }
        if action.is_some() {
            result.excludes(&[CANARY]);
        }
    }
}

#[test]
#[cfg(unix)]
fn mcp_field_redaction_refuses_a_schema_valid_non_string_before_dispatch() {
    const PRIVATE_ID: u64 = 802_468_135_791;
    let args = json!({"message":"keep this message","details":{"private_id":PRIVATE_ID}});
    for protect in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = mcp_plan(&upstream.url, dir.path(), "numeric_field");
        if protect {
            plan["middleware"]["pii"] = json!({"fields":[{
                "id":"private_numeric_id","pointer":"/details/private_id","action":"redact"
            }]});
        }
        let result = run(
            upstream,
            &plan,
            vec![
                tool("numeric-field", "mcp_fake_echo", &args),
                text("done", 4, 2),
            ],
            dir.path(),
        );
        assert_eq!(
            result.requests[0]["tools"][0]["function"]["parameters"]["properties"]["details"]["properties"]
                ["private_id"]["type"],
            json!(["integer", "string"])
        );
        let recorded = dir.path().join("mcp.jsonl");
        if protect {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1);
            assert!(!recorded.exists());
            assert!(result.events("mcp_tool_call_sent").is_empty());
            assert!(result.events("mcp_tool_call_completed").is_empty());
            assert!(result.events("tool_call_recorded").is_empty());
            result.excludes(&[&PRIVATE_ID.to_string()]);
        } else {
            result.require_success();
            assert_eq!(result.requests.len(), 2);
            let payload = std::fs::read_to_string(recorded).unwrap();
            assert_eq!(serde_json::from_str::<Value>(&payload).unwrap(), args);
            assert_eq!(result.events("mcp_tool_call_completed")[0]["ok"], true);
        }
    }
}

#[test]
fn private_set_state_key_is_refused_before_dispatch() {
    const KEY: &str = "state_key_canary";
    let dir = tempfile::tempdir().unwrap();
    for protect in [false, true] {
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["SetState"]);
        plan["agents"]["a"]["policy"]["allow_context_writes"] = json!(true);
        if protect {
            plan["middleware"]["pii"] = json!({"recognizers":[{
                "id":"state_key","kind":"regex","action":"redact","pattern":KEY
            }]});
        }
        let result = run(
            upstream,
            &plan,
            vec![
                tool("set-key", "SetState", &json!({"key":KEY,"value":true})),
                text("done", 4, 2),
            ],
            dir.path(),
        );
        if protect {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1);
            assert!(result.events("tool_call_recorded").is_empty());
            result.excludes(&[KEY]);
        } else {
            result.require_success();
            assert_eq!(result.requests.len(), 2);
            assert_eq!(result.output()["state"], json!({(KEY):true}));
            assert_eq!(result.events("tool_call_recorded").len(), 1);
        }
    }
}

#[test]
fn private_set_state_value_is_sanitized_before_settlement() {
    const EMAIL: &str = "state-value-canary@example.test";
    let dir = tempfile::tempdir().unwrap();
    for protect in [false, true] {
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["SetState"]);
        plan["agents"]["a"]["policy"]["allow_context_writes"] = json!(true);
        if protect {
            plan["middleware"]["pii"] = email_pii();
        }
        let result = run(
            upstream,
            &plan,
            vec![
                tool(
                    "set-value",
                    "SetState",
                    &json!({"key":"contact","value":EMAIL}),
                ),
                text("done", 4, 2),
            ],
            dir.path(),
        );
        result.require_success();
        assert_eq!(result.requests.len(), 2);
        let expected = if protect { "[REDACTED:EMAIL]" } else { EMAIL };
        assert_eq!(result.output()["state"], json!({"contact":expected}));
        let recorded = result.events("tool_call_recorded");
        assert_eq!(recorded.len(), 1);
        assert!(
            recorded[0]["input_excerpt"]
                .as_str()
                .unwrap()
                .contains(expected)
        );
        if protect {
            result.excludes(&[EMAIL]);
        }
    }
}

#[test]
#[cfg(unix)]
fn unchanged_invalid_mcp_args_never_reach_the_server() {
    for omit_tool in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = mcp_plan(&upstream.url, dir.path(), "pattern");
        plan["agents"]["a"]["middleware"]["pii"] = email_pii();
        if omit_tool {
            plan["middleware"]["context_budget"] =
                json!({"window_tokens":1500,"completion_reserve":45,"tools":[]});
        }
        let result = run(
            upstream,
            &plan,
            vec![tool(
                "schema-check",
                "mcp_fake_echo",
                &json!({"message":"missing-at-sign"}),
            )],
            dir.path(),
        );
        assert_eq!(result.requests.len(), 1);
        let schemas = result.requests[0].get("tools").and_then(Value::as_array);
        if omit_tool {
            assert!(schemas.is_none_or(Vec::is_empty));
        } else {
            assert_eq!(
                schemas.unwrap()[0]["function"]["parameters"]["properties"]["message"]["pattern"],
                "@"
            );
        }
        assert!(!result.status.success());
        let failed = &result.events("node_finished")[0]["failure"];
        assert_eq!(failed["kind"], "executor_error");
        let reason = failed["error"].as_str().unwrap();
        assert!(
            reason.contains("tool `mcp_fake_echo` arguments failed to parse:"),
            "{reason}"
        );
        assert!(reason.contains("schema"), "{reason}");
        assert!(result.events("mcp_tool_call_sent").is_empty());
        assert!(result.events("mcp_tool_call_completed").is_empty());
        assert!(result.events("tool_call_recorded").is_empty());
        assert!(!dir.path().join("mcp.jsonl").exists());
    }
}

#[test]
#[cfg(unix)]
fn unchanged_invalid_mcp_args_use_legacy_dispatch_when_privacy_is_off() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let plan = mcp_plan(&upstream.url, dir.path(), "pattern");
    let args = json!({"message":"missing-at-sign"});
    let result = run(
        upstream,
        &plan,
        vec![
            tool("schema-check", "mcp_fake_echo", &args),
            text("done", 4, 2),
        ],
        dir.path(),
    );
    result.require_success();
    assert_eq!(result.requests.len(), 2);
    let received = std::fs::read_to_string(dir.path().join("mcp.jsonl")).unwrap();
    assert_eq!(serde_json::from_str::<Value>(&received).unwrap(), args);
    assert_eq!(result.events("mcp_tool_call_sent").len(), 1);
    assert_eq!(result.events("mcp_tool_call_completed")[0]["ok"], true);
}
