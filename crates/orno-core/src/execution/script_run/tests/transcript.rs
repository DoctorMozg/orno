//! The transcript an agent call returns.

use super::*;

#[tokio::test]
async fn a_successful_agent_call_returns_its_transcript_and_a_failed_one_does_not() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "const r = await ctx.agent.lens(\"hello\");\n\
         let failed;\n\
         try { await ctx.agent.lens(\"boom\"); } catch (e) { failed = \"transcript\" in e; }\n\
         return { transcript: r.transcript, failed };",
    );
    let transport = FakeTransport::new(|req| {
        if req.prompt.contains("boom") {
            Err(LlmError::Rejected("nope".to_string()))
        } else {
            Ok(text_reply(&format!("echo: {}", req.prompt)))
        }
    });

    let done = run_script(&s, transport, 1).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let output = done.outcome.output.expect("output");
    assert_eq!(
        output["transcript"],
        json!([
            { "role": "user", "content": "hello" },
            { "role": "assistant", "content": "echo: hello" },
        ])
    );
    assert_eq!(output["failed"], false, "failure transcripts stay in Rust");
}

#[tokio::test]
async fn a_secret_in_a_tool_result_is_redacted_in_the_transcript_and_the_recording() {
    let secret = "hunter2-hunter2";
    let root = TempDir::new().expect("tempdir");
    std::fs::write(root.path().join("note.txt"), format!("token={secret}\n")).expect("write note");
    let mut spec = spec_json(&budget(4, 30));
    let lens = &mut spec["agents"]["lens"];
    lens["allowed_tools"] = json!(["Read"]);
    lens["policy"]["max_iterations"] = json!(2);
    lens["policy"]["max_tool_calls"] = json!(1);
    lens["policy"]["roots"] = json!([root.path()]);
    let s = script(
        &spec,
        "return (await ctx.agent.lens(\"read it\")).transcript;",
    );
    let transport = FakeTransport::new(|req| {
        if !req.messages.is_empty() {
            return Ok(text_reply("done"));
        }
        let mut reply = text_reply("");
        reply.finish_reason = Some("tool_calls".to_string());
        reply.tool_calls = vec![crate::llm::OrnoChatToolCall {
            call_id: "c1".to_string(),
            fn_name: "Read".to_string(),
            fn_arguments: json!({ "path": "note.txt" }),
        }];
        Ok(reply)
    });
    let recording = s.dir.path().join("run.ndjson");
    let setup = TapeSetup {
        record_to: Some(recording.clone()),
        redactor: Some(Arc::new(Redactor::new(&BTreeMap::from([(
            "TOKEN".to_string(),
            secret.to_string(),
        )])))),
        builtin_tools: true,
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, transport, 1, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let transcript = done.outcome.output.expect("transcript");
    let result = transcript
        .as_array()
        .expect("transcript is a list")
        .iter()
        .find(|m| m["role"] == "tool_result" && m["call_id"] == "c1")
        .expect("the Read result is in the transcript");
    let content = result["content"].as_str().expect("content");
    assert!(
        !content.contains(secret) && content.contains("***"),
        "{content}"
    );
    let entry = read_tape::<Value>(&recording)
        .expect("read recording")
        .into_iter()
        .find(|line| line["type"] == "call")
        .expect("recorded agent call");
    let recorded = &entry["result"]["resolved"]["transcript"];
    assert_eq!(recorded, &transcript);
    assert!(!recorded.to_string().contains(secret), "{recorded}");
}

const MALFORMED_TRANSCRIPT_JS: &str = "try { await ctx.agent.lens(\"go\"); return \"returned\"; } \
     catch (e) { return [e.kind, e.message]; }";

/// Rewrites only the executor's fixed `visible answer` text.
fn redact_answer_text(spec: &mut Value) {
    // Agent level, so the run output that `outcome_of` protects is left alone.
    spec["agents"]["lens"]["middleware"]["pii"] = regex_pii("visible");
}

#[rstest::rstest]
#[case::string(json!("foo"), None, false, "`transcript`")]
#[case::null(Value::Null, None, false, "`transcript`")]
#[case::string_unrelated_redaction(json!("foo"), None, true, "`transcript`")]
#[case::null_unrelated_redaction(Value::Null, None, true, "`transcript`")]
#[case::string_with_secret(
    json!(format!("foo {SECRET}")),
    Some(Guard::Redactor),
    false,
    "`transcript`"
)]
#[case::bad_message(
    json!([{ "role": "user", "content": "go" }, { "role": "wizard", "content": "foo" }]),
    None,
    false,
    "`transcript[1]`"
)]
#[tokio::test]
async fn a_transcript_that_is_not_a_message_list_is_an_executor_error(
    #[case] transcript: Value,
    #[case] guard: Option<Guard>,
    #[case] redact_text: bool,
    #[case] names: &str,
) {
    let mut spec = spec_json(&budget(4, 30));
    let mut setup = TapeSetup::default();
    if let Some(guard) = guard {
        guard.install(&mut spec, &mut setup);
    }
    if redact_text {
        redact_answer_text(&mut spec);
    }
    let s = script(&spec, MALFORMED_TRANSCRIPT_JS);
    let recording = s.dir.path().join("run.ndjson");
    setup.record_to = Some(recording.clone());
    let agent = CapturingAgent::answering(transcript);

    let done = run_with_agent(&s, &agent, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    let output = done.outcome.output.clone().expect("script output");
    assert_eq!(output[0], "executor_error", "{output}");
    let message = output[1].as_str().expect("error message");
    assert!(message.contains(names), "{message}");
    for content in ["foo", "wizard", SECRET] {
        assert!(!message.contains(content), "{content} echoed in {message}");
    }
    assert_eq!(dispatched(&agent), 1);
    assert_no_leak(&done, &recording);
}

#[tokio::test]
async fn an_absent_transcript_with_an_unrelated_redaction_still_returns() {
    let mut spec = spec_json(&budget(4, 30));
    redact_answer_text(&mut spec);
    let s = script(&spec, MALFORMED_TRANSCRIPT_JS);
    let agent = Arc::new(CapturingAgent::default());

    let done = run_with_agent(&s, &agent, TapeSetup::default()).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    assert_eq!(done.outcome.output, Some(json!("returned")));
}

#[tokio::test]
async fn a_long_transcript_is_not_capped_by_the_node_limit() {
    // Over the privacy check's 64k-node cap when protected as one value.
    const MESSAGES: usize = 70_000;
    let mut spec = spec_json(&budget(4, 120));
    spec["middleware"]["pii"] = email_pii("redact");
    let s = script(
        &spec,
        "const r = await ctx.agent.lens(\"go\");\n\
         const r2 = await ctx.agent.lens(\"more\", { history: r.transcript });\n\
         return { n: r.transcript.length, text: r2.text };",
    );
    let agent = CapturingAgent::answering(Value::Array(vec![
        json!({ "role": "user", "content": "m" });
        MESSAGES
    ]));

    let done = run_with_agent(&s, &agent, TapeSetup::default()).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    assert_eq!(
        done.outcome.output,
        Some(json!({ "n": MESSAGES, "text": "visible answer" }))
    );
    assert_eq!(
        agent.requests.lock().expect("lock")[1].history.len(),
        MESSAGES
    );
}
