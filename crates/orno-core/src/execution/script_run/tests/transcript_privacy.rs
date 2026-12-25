//! Privacy rules applied to transcripts, history and reasoning.

use super::*;

/// Under the 1 MiB privacy cap alone; six of them are over it.
const BIG: usize = 200 * 1024;
/// Over the privacy layer's `MAX_PAYLOAD_BYTES` (1 MiB) cap for one protected value.
const OVER_CAP: usize = 1100 * 1024;

fn text_part(text: &str) -> Value {
    json!({ "type": "text", "text": text })
}

fn sig_part(signature: &str) -> Value {
    json!({ "type": "signature", "signature": signature })
}

fn block_part(data: &Value) -> Value {
    json!({ "type": "block", "data": data })
}

/// A prompt, one `Read` call carrying `reasoning`, and that call's result.
fn tool_turn(reasoning: &[Value], content: &str) -> Value {
    json!([
        { "role": "user", "content": "go" },
        {
            "role": "tool_calls",
            "calls": [{ "call_id": "c1", "fn_name": "Read", "fn_arguments": {} }],
            "reasoning": reasoning,
        },
        { "role": "tool_result", "call_id": "c1", "content": content },
    ])
}

/// A tool turn with nothing in it for a recognizer or the redactor to change.
fn clean_turn() -> Value {
    tool_turn(&[text_part("t"), sig_part("s")], "done")
}

/// Runs `body` and returns the error's name and kind when the call throws.
fn caught(body: &str) -> String {
    format!("try {{ {body} }} catch (error) {{ return [error.name, error.kind]; }}")
}

#[tokio::test]
async fn a_transcript_over_the_privacy_cap_returns_and_continues_as_history() {
    let mut spec = spec_json(&budget(4, 30));
    let mut setup = TapeSetup::default();
    Guard::Pii.install(&mut spec, &mut setup);
    let head = format!("mail {} ", Guard::Pii.mask());
    let s = script(
        &spec,
        &format!(
            "const r = await ctx.agent.lens(\"go\");\n\
             const r2 = await ctx.agent.lens(\"more\", {{ history: r.transcript }});\n\
             return {{ n: r.transcript.length, head: r.transcript[2].content.slice(0, {}), text: r2.text }};",
            head.len()
        ),
    );
    let transcript: Vec<Value> = (0..6)
        .map(|i| {
            let role = if i % 2 == 0 { "user" } else { "assistant" };
            let filler = "x".repeat(BIG);
            let content = if i == 2 {
                format!("mail {EMAIL} {filler}")
            } else {
                filler
            };
            json!({ "role": role, "content": content })
        })
        .collect();
    let agent = CapturingAgent::answering(Value::Array(transcript));
    let recording = s.dir.path().join("run.ndjson");
    setup.record_to = Some(recording.clone());

    let done = run_with_agent(&s, &agent, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    assert_eq!(
        done.outcome.output,
        Some(json!({ "n": 6, "head": head, "text": "visible answer" }))
    );
    let history = history_of(&agent, 1);
    let history = history.as_array().expect("history is a list");
    assert_eq!(history.len(), 6);
    for message in history {
        let content = message["content"].as_str().expect("content");
        assert!(content.len() >= BIG, "a history message was cut");
    }
    assert_no_leak(&done, &recording);
}

#[rstest::rstest]
#[case::result(
    Some(json!([{ "role": "user", "content": "x".repeat(OVER_CAP) }])),
    String::new()
)]
#[case::history(
    None,
    format!(r#", {{ history: [{{ role: "user", content: "x".repeat({OVER_CAP}) }}] }}"#)
)]
#[case::history_atomic(
    None,
    format!(r#", {{ history: [
        {{ role: "user", content: "a" }},
        {{ role: "user", content: "x".repeat({OVER_CAP}) }},
        {{ role: "user", content: "b" }},
    ] }}"#)
)]
#[tokio::test]
async fn a_single_message_over_the_privacy_cap_still_blocks(
    #[case] transcript: Option<Value>,
    #[case] options: String,
) {
    // An over-cap result is caught after its call ran; an over-cap history before.
    let expected_dispatches = usize::from(transcript.is_some());
    let mut spec = spec_json(&budget(4, 30));
    spec["middleware"]["pii"] = email_pii("redact");
    let s = script(
        &spec,
        &caught(&format!(
            "await ctx.agent.lens(\"go\"{options}); return \"returned\";"
        )),
    );
    let agent = match transcript {
        Some(transcript) => CapturingAgent::answering(transcript),
        None => Arc::new(CapturingAgent::default()),
    };

    let done = run_with_agent(&s, &agent, TapeSetup::default()).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    assert_eq!(
        done.outcome.output,
        Some(json!(["OrnoError", "privacy_blocked"]))
    );
    assert_eq!(dispatched(&agent), expected_dispatches);
}

#[rstest::rstest]
#[case::secret_in_text(
    Guard::Redactor,
    vec![text_part(&format!("plan {SECRET}")), sig_part("sig-a"), text_part("check the file")],
    None
)]
#[case::email_in_text(
    Guard::Pii,
    vec![text_part(&format!("plan {EMAIL}")), sig_part("sig-a"), text_part("check the file")],
    None
)]
#[case::secret_in_signature(
    Guard::Redactor,
    vec![text_part("check the file"), sig_part(SECRET)],
    None
)]
#[case::text_dropped_takes_blocks(
    Guard::Redactor,
    vec![
        text_part(&format!("plan {SECRET}")),
        block_part(&json!({ "type": "redacted_thinking", "data": "opaque" })),
        sig_part("sig-a"),
    ],
    None
)]
#[case::secret_in_block(
    Guard::Redactor,
    vec![
        block_part(&json!({ "type": "reasoning.encrypted", "data": SECRET })),
        text_part("check the file"),
        sig_part("sig-a"),
    ],
    Some(vec![text_part("check the file"), sig_part("sig-a")])
)]
#[case::clean_reasoning_kept(
    Guard::Redactor,
    vec![
        text_part("check the file"),
        sig_part("sig-a"),
        block_part(&json!({ "type": "reasoning.encrypted", "data": "opaque" })),
    ],
    Some(vec![
        text_part("check the file"),
        sig_part("sig-a"),
        block_part(&json!({ "type": "reasoning.encrypted", "data": "opaque" })),
    ])
)]
#[tokio::test]
async fn reasoning_the_policy_would_change_is_dropped_from_the_transcript(
    #[case] guard: Guard,
    #[case] reasoning: Vec<Value>,
    #[case] expected: Option<Vec<Value>>,
) {
    let mut spec = spec_json(&budget(4, 30));
    let mut setup = TapeSetup::default();
    guard.install(&mut spec, &mut setup);
    let s = script(&spec, "return (await ctx.agent.lens(\"go\")).transcript;");
    let sent = tool_turn(&reasoning, &format!("token={}", guard.canary()));
    let agent = CapturingAgent::answering(sent.clone());
    let recording = s.dir.path().join("run.ndjson");
    setup.record_to = Some(recording.clone());

    let done = run_with_agent(&s, &agent, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    let transcript = done.outcome.output.clone().expect("transcript");
    assert_eq!(
        transcript[1].get("reasoning"),
        expected.map(Value::Array).as_ref(),
        "reasoning a policy changes is dropped, never rewritten"
    );
    assert_eq!(transcript[1]["calls"], sent[1]["calls"]);
    assert_eq!(transcript[2]["content"], format!("token={}", guard.mask()));
    let entry = read_tape::<Value>(&recording)
        .expect("read recording")
        .into_iter()
        .find(|line| line["type"] == "call")
        .expect("recorded agent call");
    assert_eq!(entry["result"]["resolved"]["transcript"], transcript);
    assert_no_leak(&done, &recording);
}

#[rstest::rstest]
#[case::secret_in_text(
    Guard::Redactor,
    vec![text_part(&format!("plan {SECRET}")), sig_part("sig-a"), text_part("check the file")],
    None
)]
#[case::email_in_text(
    Guard::Pii,
    vec![text_part(&format!("plan {EMAIL}")), sig_part("sig-a"), text_part("check the file")],
    None
)]
#[case::secret_in_block(
    Guard::Redactor,
    vec![
        block_part(&json!({ "type": "reasoning.encrypted", "data": SECRET })),
        text_part("check the file"),
        sig_part("sig-a"),
    ],
    Some(vec![text_part("check the file"), sig_part("sig-a")])
)]
#[tokio::test]
async fn reasoning_the_policy_would_change_is_dropped_from_history(
    #[case] guard: Guard,
    #[case] reasoning: Vec<Value>,
    #[case] expected: Option<Vec<Value>>,
) {
    let mut spec = spec_json(&budget(4, 30));
    let mut setup = TapeSetup::default();
    guard.install(&mut spec, &mut setup);
    let sent = tool_turn(&reasoning, "r");
    let s = script(
        &spec,
        &format!("return (await ctx.agent.lens(\"go on\", {{ history: {sent} }})).text;"),
    );
    let agent = Arc::new(CapturingAgent::default());

    let done = run_with_agent(&s, &agent, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    let history = history_of(&agent, 0);
    assert_eq!(
        history[1].get("reasoning"),
        expected.map(Value::Array).as_ref(),
        "reasoning a policy changes is dropped, never rewritten"
    );
    assert_eq!(history[1]["calls"], sent[1]["calls"]);
    // Events and the recording never carry admitted history, so the executor's copy is the surface.
    assert_free_of_canaries(&history.to_string());
}

const PII_TAG: &str = "pii-tag-7";

#[rstest::rstest]
#[case::tag_in_signature(
    vec![text_part("check the file"), sig_part(PII_TAG)],
    Some(vec![text_part("check the file"), sig_part(PII_TAG)])
)]
#[case::tag_in_opaque_block(
    vec![
        block_part(&json!({
            "type": "reasoning.encrypted",
            "data": PII_TAG,
            "encrypted_content": PII_TAG,
            "signature": PII_TAG,
        })),
        text_part("check the file"),
    ],
    Some(vec![
        block_part(&json!({
            "type": "reasoning.encrypted",
            "data": PII_TAG,
            "encrypted_content": PII_TAG,
            "signature": PII_TAG,
        })),
        text_part("check the file"),
    ])
)]
#[case::tag_in_non_object_block_data(
    vec![block_part(&json!(PII_TAG)), text_part("check the file")],
    Some(vec![block_part(&json!(PII_TAG)), text_part("check the file")])
)]
#[case::tag_beside_empty_readable_field(
    vec![
        block_part(&json!({ "type": "reasoning.summary", "summary": "", "data": PII_TAG })),
        text_part("check the file"),
    ],
    Some(vec![
        block_part(&json!({ "type": "reasoning.summary", "summary": "", "data": PII_TAG })),
        text_part("check the file"),
    ])
)]
#[case::tag_in_readable_block_field(
    vec![
        block_part(&json!({ "type": "reasoning.summary", "summary": PII_TAG, "signature": "s" })),
        text_part("check the file"),
        sig_part("sig-a"),
    ],
    Some(vec![text_part("check the file"), sig_part("sig-a")])
)]
#[case::tag_in_text(
    vec![text_part(&format!("plan {PII_TAG}")), sig_part("sig-a")],
    None
)]
#[case::secret_in_signature_under_pii(
    vec![text_part("check the file"), sig_part(SECRET)],
    None
)]
#[case::secret_in_opaque_block_under_pii(
    vec![
        block_part(&json!({ "type": "reasoning.encrypted", "data": SECRET })),
        text_part("check the file"),
        sig_part("sig-a"),
    ],
    Some(vec![text_part("check the file"), sig_part("sig-a")])
)]
#[tokio::test]
async fn pii_rules_skip_opaque_reasoning_but_secrets_do_not(
    #[case] reasoning: Vec<Value>,
    #[case] expected: Option<Vec<Value>>,
) {
    let mut spec = spec_json(&budget(4, 30));
    let mut setup = TapeSetup::default();
    Guard::Redactor.install(&mut spec, &mut setup);
    // Agent level: a pipeline-level rule would also redact kept tags in the run output.
    spec["agents"]["lens"]["middleware"]["pii"] = regex_pii("pii-tag-[0-9]+");
    let s = script(&spec, "return (await ctx.agent.lens(\"go\")).transcript;");
    let sent = tool_turn(&reasoning, "done");
    let agent = CapturingAgent::answering(sent.clone());

    let done = run_with_agent(&s, &agent, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    let transcript = done.outcome.output.clone().expect("transcript");
    assert_eq!(
        transcript[1].get("reasoning"),
        expected.map(Value::Array).as_ref(),
        "PII rules see readable reasoning only; secrets are caught everywhere"
    );
    assert_eq!(transcript[1]["calls"], sent[1]["calls"]);
    let events = json!(done.events).to_string();
    assert!(!events.contains(SECRET), "secret leaked into events");
}

#[rstest::rstest]
#[case::call_id("/transcript/1/calls/0/call_id")]
#[case::fn_name("/transcript/1/calls/0/fn_name")]
#[case::result_call_id("/transcript/2/call_id")]
#[tokio::test]
async fn a_field_rule_on_a_transcript_identity_field_blocks(#[case] pointer: &str) {
    let s = script(
        &spec_with_field_rule(pointer),
        &caught("return (await ctx.agent.lens(\"go\")).transcript;"),
    );
    let agent = CapturingAgent::answering(clean_turn());

    let done = run_with_agent(&s, &agent, TapeSetup::default()).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    assert_eq!(
        done.outcome.output,
        Some(json!(["OrnoError", "privacy_blocked"]))
    );
}

#[tokio::test]
async fn a_secret_in_a_transcript_identity_field_blocks() {
    let mut spec = spec_json(&budget(4, 30));
    let mut setup = TapeSetup::default();
    Guard::Redactor.install(&mut spec, &mut setup);
    let s = script(
        &spec,
        &caught("return (await ctx.agent.lens(\"go\")).transcript;"),
    );
    let call_id = json!(format!("call-{SECRET}"));
    let mut turn = clean_turn();
    turn[1]["calls"][0]["call_id"] = call_id.clone();
    turn[2]["call_id"] = call_id;
    let agent = CapturingAgent::answering(turn);

    let done = run_with_agent(&s, &agent, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    assert_eq!(
        done.outcome.output,
        Some(json!(["OrnoError", "privacy_blocked"]))
    );
}

#[rstest::rstest]
#[case::result_call_id("/history/2/call_id")]
#[case::fn_name("/history/1/calls/0/fn_name")]
#[tokio::test]
async fn a_field_rule_on_a_history_identity_field_blocks(#[case] pointer: &str) {
    let turn = clean_turn();
    let s = script(
        &spec_with_field_rule(pointer),
        &caught(&format!(
            "await ctx.agent.lens(\"go on\", {{ history: {turn} }}); return \"dispatched\";"
        )),
    );
    let agent = Arc::new(CapturingAgent::default());

    let done = run_with_agent(&s, &agent, TapeSetup::default()).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    assert_eq!(
        done.outcome.output,
        Some(json!(["OrnoError", "privacy_blocked"]))
    );
    assert_eq!(
        dispatched(&agent),
        0,
        "a history with a redacted identity field reached the executor"
    );
}

#[rstest::rstest]
#[case::transcript_content("/transcript/2/content")]
#[case::history_content("/history/2/content")]
#[tokio::test]
async fn field_rules_still_reach_messages_by_their_list_path(#[case] pointer: &str) {
    let turn = clean_turn();
    let s = script(
        &spec_with_field_rule(pointer),
        &format!("return (await ctx.agent.lens(\"go\", {{ history: {turn} }})).transcript;"),
    );
    let agent = CapturingAgent::answering(turn.clone());

    let done = run_with_agent(&s, &agent, TapeSetup::default()).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    let observed = json!({
        "transcript": done.outcome.output.clone().expect("transcript"),
        "history": history_of(&agent, 0),
    });
    let mut expected = json!({ "transcript": turn, "history": turn });
    *expected
        .pointer_mut(pointer)
        .expect("pointer into the turn") = json!("[REDACTED:FIELD]");
    assert_eq!(observed, expected, "only the targeted field changes");
}

#[tokio::test]
async fn a_field_rule_on_a_reasoning_path_drops_the_reasoning() {
    let turn = clean_turn();
    let s = script(
        &spec_with_field_rule("/transcript/1/reasoning/0/text"),
        "return (await ctx.agent.lens(\"go\")).transcript;",
    );
    let agent = CapturingAgent::answering(turn.clone());

    let done = run_with_agent(&s, &agent, TapeSetup::default()).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    let mut expected = turn;
    expected[1]
        .as_object_mut()
        .expect("tool_calls message")
        .remove("reasoning");
    assert_eq!(done.outcome.output, Some(expected));
}

#[tokio::test]
async fn a_digit_pattern_does_not_see_message_positions() {
    let mut spec = spec_json(&budget(4, 30));
    // Anchored, so the call name `lens` and node id `lens#1` stay admissible.
    spec["middleware"]["pii"] = json!({ "recognizers": [
        { "kind": "regex", "id": "digits", "action": "block", "pattern": "^[0-9]+$" }
    ] });
    let s = script(
        &spec,
        "const r = await ctx.agent.lens(\"go\");\n\
         await ctx.agent.lens(\"again\", { history: r.transcript });\n\
         return r.transcript.length;",
    );
    let agent = CapturingAgent::answering(json!([
        { "role": "user", "content": "go" },
        { "role": "assistant", "content": "ok" },
        { "role": "user", "content": "more" },
    ]));

    let done = run_with_agent(&s, &agent, TapeSetup::default()).await;

    assert!(done.outcome.ok, "{:?}", done.outcome.error);
    assert_eq!(done.outcome.output, Some(json!(3)));
    assert_eq!(dispatched(&agent), 2);
}
