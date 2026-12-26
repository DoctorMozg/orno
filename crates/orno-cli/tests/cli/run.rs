//! Runs and the events they print.

use super::*;

/// `orno` with `ScriptedTransport` answering from the JSON array at `responses`.
fn orno_with_scripted_transport(responses: &std::path::Path) -> Command {
    require_test_transport();
    let mut cmd = orno();
    cmd.env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", responses);
    cmd
}

#[test]
fn run_emits_lifecycle_events() {
    let assert = orno_with_dummy_transport()
        .args(["run", "../../examples/hello/pipeline.js"])
        .assert()
        .success();
    let events = stdout_events(&assert);

    let types: Vec<_> = events
        .iter()
        .map(|e| e["event"]["type"].as_str().expect("type").to_string())
        .collect();
    assert_eq!(types.first().map(String::as_str), Some("run_started"));
    assert_eq!(types.last().map(String::as_str), Some("run_finished"));
    let seqs: Vec<_> = events
        .iter()
        .map(|e| e["seq"].as_u64().expect("seq"))
        .collect();
    assert!(seqs.windows(2).all(|w| w[0] < w[1]), "{seqs:?}");
    assert_eq!(
        events[0]["schema_version"], 10,
        "run_started is a schema 10 shape"
    );
}

#[cfg(feature = "test-transport")]
#[test]
fn scripted_transport_env_reports_missing_and_invalid_tapes() {
    require_test_transport();
    let spec =
        json!({ "budget": budget(), "agents": { "a": agent("openrouter", &strict_policy()) } });
    let (dir, path) = write_script(&[], &spec, "return (await ctx.agent.a(\"hi\")).text;");

    // Missing ORNO_TEST_SCRIPTED_TAPE reports the required variable name.
    orno()
        .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env_remove("ORNO_TEST_SCRIPTED_TAPE")
        .args(["run", &path])
        .assert()
        .failure()
        .stderr(contains("ORNO_TEST_SCRIPTED_TAPE"));

    // Unreadable tape path surfaces a contextual read error.
    let missing_tape = dir.path().join("missing.json");
    orno_with_scripted_transport(&missing_tape)
        .args(["run", &path])
        .assert()
        .failure()
        .stderr(contains("reading scripted tape"));

    // Malformed tape JSON surfaces a contextual parse error.
    let bad_tape = dir.path().join("bad.json");
    std::fs::write(&bad_tape, "not-json").expect("write bad tape");
    orno_with_scripted_transport(&bad_tape)
        .args(["run", &path])
        .assert()
        .failure()
        .stderr(contains("parsing scripted tape"));

    // Valid tape with request sink records requests cleanly.
    let good_tape = dir.path().join("good.json");
    let req_sink = dir.path().join("requests.ndjson");
    std::fs::write(
        &good_tape,
        json!([{"content": "ok", "finish_reason": "stop", "usage": null, "tool_calls": []}])
            .to_string(),
    )
    .expect("write good tape");
    orno_with_scripted_transport(&good_tape)
        .env("ORNO_TEST_SCRIPTED_REQUESTS", &req_sink)
        .args(["run", &path])
        .assert()
        .success();
    assert!(req_sink.exists());
}

#[test]
fn a_failing_command_resolves_with_ok_false_and_the_run_continues() {
    let spec = json!({
        "budget": budget(),
        "commands": { "fail": { "argv": ["sh", "-c", "echo boom >&2; exit 3"] } },
    });
    let (_dir, path) = write_script(
        &[],
        &spec,
        "const r = await ctx.cmd.fail(); return { ok: r.ok, code: r.exit_code, err: r.stderr.trim() };",
    );

    let assert = orno_with_dummy_transport()
        .args(["run", &path])
        .assert()
        .success();
    let events = stdout_events(&assert);
    let end = &events.last().expect("events")["event"];
    assert_eq!(
        end["output"],
        json!({ "ok": false, "code": 3, "err": "boom" })
    );
    let finished = events
        .iter()
        .find(|e| e["event"]["type"] == "node_finished")
        .expect("node_finished");
    assert_eq!(finished["event"]["ok"], false);
    assert_eq!(finished["event"]["failure"]["kind"], "node_payload_failure");
}

#[test]
fn agent_iteration_limit_reports_a_typed_failure() {
    // A strictness termination must reach the wire as its typed failure,
    // not the generic `executor_error` fallback.
    let mut policy = strict_policy();
    policy["allowed_tools"] = json!(["SetState"]);
    policy["policy"]["max_tool_calls"] = json!(5);
    policy["policy"]["allow_context_writes"] = json!(true);
    let spec = json!({ "budget": budget(), "agents": { "a": agent("openrouter", &policy) } });
    let (dir, path) = write_script(&[], &spec, "return (await ctx.agent.a(\"loop\")).text;");
    let responses = dir.path().join("responses.json");
    std::fs::write(
        &responses,
        json!([{
            "content": "",
            "finish_reason": "tool_calls",
            "usage": null,
            "tool_calls": [{"call_id": "c1", "fn_name": "SetState",
                "fn_arguments": {"key": "a", "value": 1}}]
        }])
        .to_string(),
    )
    .expect("write responses");

    let assert = orno_with_scripted_transport(&responses)
        .args(["run", &path])
        .assert()
        .failure();
    let events = stdout_events(&assert);
    let failure = events
        .iter()
        .find(|e| e["event"]["type"] == "node_finished")
        .map(|e| e["event"]["failure"].clone())
        .expect("node_finished");
    assert_eq!(failure["kind"], "iteration_limit_exceeded", "{failure}");
    assert_eq!(failure["max_iterations"], 1, "{failure}");
}

#[test]
fn provider_key_from_env_is_redacted_in_events() {
    // The key is never declared in `secrets`; the CLI must still redact it
    // because the pipeline uses the `openai` provider.
    let key = "sk-live-provider-key-0123456789";
    let spec = json!({ "budget": budget(), "agents": { "a": agent("openai", &strict_policy()) } });
    let (dir, path) = write_script(&[], &spec, "return (await ctx.agent.a(\"hi\")).text;");
    let responses = dir.path().join("responses.json");
    std::fs::write(
        &responses,
        format!(r#"[{{"content": "the key is {key}", "finish_reason": "stop"}}]"#),
    )
    .expect("write responses");

    let assert = orno_with_scripted_transport(&responses)
        .env("OPENAI_API_KEY", key)
        .args(["run", &path])
        .assert()
        .success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).expect("utf8");
    assert!(!stdout.contains(key), "provider key leaked: {stdout}");
    assert!(stdout.contains("the key is ***"), "stdout: {stdout}");
}
