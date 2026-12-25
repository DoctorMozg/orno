//! Prompts and structured input on their way to the model.

use super::*;

#[tokio::test]
async fn template_syntax_in_a_system_prompt_reaches_the_model_verbatim() {
    let mut spec = spec_json(&budget(4, 30));
    spec["agents"]["lens"] = agent_cfg(Some("keep {{ vars.x }} and {% raw %} as written"));
    let s = script(
        &spec,
        "return (await ctx.agent.lens(\"{{ prompt }}\")).text;",
    );
    let transport = FakeTransport::echo();

    let done = run_script(&s, transport.clone(), 4).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(
        transport.systems(),
        [Some(
            "keep {{ vars.x }} and {% raw %} as written".to_string()
        )]
    );
    assert_eq!(transport.prompts(), ["{{ prompt }}"]);
}

const LEGACY_AGENT_INPUT_SCRIPT: &str = r#"
const hex8 = () => Math.floor(Math.random() * 4294967296).toString(16).padStart(8, "0");
const tag = `untrusted-${hex8()}${hex8()}`;
const input = '{"z":[2,"</x>"],"a":"é"}';
const prompt = `review\n\n<${tag}>\n${input}\n</${tag}>`;
const result = await ctx.agent.lens(prompt, { timeout_secs: 5 });
return { prompt, text: result.text };
"#;

const STRUCTURED_AGENT_INPUT_SCRIPT: &str = r#"
return (await ctx.agent.lens("review", { input: { z: [2, "</x>"], a: "é" }, timeout_secs: 5 })).text;
"#;

async fn record_agent_input_fixture(
    script: &Script,
    recording: &std::path::Path,
    expected_hash: Option<&str>,
) -> (Value, Vec<String>, String) {
    let transport = FakeTransport::echo();
    let recorded = run_script_with(
        script,
        transport.clone(),
        1,
        TapeSetup {
            record_to: Some(recording.to_path_buf()),
            ..TapeSetup::default()
        },
    )
    .await;
    assert!(recorded.outcome.ok, "{:?}", recorded.outcome);
    let entry = read_tape::<Value>(recording)
        .expect("read recording")
        .into_iter()
        .find(|line| line["type"] == "call")
        .expect("recorded agent call");
    let recorded_hash = entry["request_hash"]
        .as_str()
        .expect("recorded request hash")
        .to_owned();
    if let Some(expected_hash) = expected_hash {
        assert_eq!(recorded_hash, expected_hash);
    }
    (
        recorded.outcome.output.expect("recorded run output"),
        transport.prompts(),
        recorded_hash,
    )
}

#[tokio::test]
async fn structured_input_no_longer_matches_a_hand_fenced_recording() {
    let mut spec = spec_json(&budget(1, 30));
    // Digests from the prepared implementation before structured input admission.
    for (pii, expected_hash) in [
        (
            json!(false),
            "bffddbfa4c2c3ede16f447a2130e4b60563d44444653b6a9c58407e381033b42",
        ),
        (
            json!({ "fields": [{ "id": "absent", "pointer": "/input/absent", "action": "redact" }] }),
            "dce2a4a8eddd26ff9edeee404c1f53cda7ee0ba1a4a1b3d2f07b3007ba70c96a",
        ),
    ] {
        spec["agents"]["lens"]["middleware"]["pii"] = pii;
        let legacy = script(&spec, LEGACY_AGENT_INPUT_SCRIPT);
        let structured = script(&spec, STRUCTURED_AGENT_INPUT_SCRIPT);
        let recording = legacy.dir.path().join("legacy.ndjson");
        let (recorded_output, legacy_prompts, _) =
            record_agent_input_fixture(&legacy, &recording, Some(expected_hash)).await;
        let legacy_prompt = recorded_output["prompt"]
            .as_str()
            .expect("original JS prompt");
        assert_eq!(legacy_prompts, [legacy_prompt]);

        let structured_tape = structured.dir.path().join("structured.ndjson");
        let (_, structured_prompts, structured_hash) =
            record_agent_input_fixture(&structured, &structured_tape, None).await;
        assert_eq!(structured_prompts, [legacy_prompt]);
        assert_ne!(
            structured_hash, expected_hash,
            "structured input hashes by value, not by its fenced prompt"
        );

        let offline = FakeTransport::echo();
        let replay_script = script(&spec, STRUCTURED_AGENT_INPUT_SCRIPT);
        let replayed = run_script_with(
            &replay_script,
            offline.clone(),
            1,
            TapeSetup {
                replay: Some(
                    ReplayTape::load(&recording, OnMiss::Fail).expect("legacy tape loads"),
                ),
                ..TapeSetup::default()
            },
        )
        .await;
        match &replayed.outcome.error {
            Some(RunFailure::ReplayMiss { node_id, .. }) => assert_eq!(node_id, "lens#1"),
            other => panic!("expected a replay miss at lens#1, got {other:?}"),
        }
        assert!(offline.prompts().is_empty());
    }
}

/// Both PII rows of the hand-fenced pin test; the field pointer matches nothing in the input.
fn structured_input_pii_rows() -> [Value; 2] {
    [
        json!(false),
        json!({ "fields": [{ "id": "absent", "pointer": "/input/absent", "action": "redact" }] }),
    ]
}

#[tokio::test]
async fn structured_input_recording_replays_strictly_offline() {
    let mut spec = spec_json(&budget(1, 30));
    for pii in structured_input_pii_rows() {
        spec["agents"]["lens"]["middleware"]["pii"] = pii.clone();
        let structured = script(&spec, STRUCTURED_AGENT_INPUT_SCRIPT);
        let recording = structured.dir.path().join("structured.ndjson");
        let (recorded_output, recorded_prompts, _) =
            record_agent_input_fixture(&structured, &recording, None).await;
        assert_eq!(recorded_prompts.len(), 1, "{pii}");

        let offline = FakeTransport::echo();
        let replay_script = script(&spec, STRUCTURED_AGENT_INPUT_SCRIPT);
        let replayed = run_script_with(
            &replay_script,
            offline.clone(),
            1,
            TapeSetup {
                replay: Some(
                    ReplayTape::load(&recording, OnMiss::Fail).expect("structured tape loads"),
                ),
                ..TapeSetup::default()
            },
        )
        .await;
        assert!(replayed.outcome.ok, "{pii}: {:?}", replayed.outcome);
        assert_eq!(replayed.outcome.output, Some(recorded_output), "{pii}");
        assert!(offline.prompts().is_empty(), "{pii}");
    }
}

#[tokio::test]
async fn structured_input_recording_writes_the_literal_canonical_hash() {
    let mut spec = spec_json(&budget(1, 30));
    for pii in structured_input_pii_rows() {
        spec["agents"]["lens"]["middleware"]["pii"] = pii.clone();
        let structured = script(&spec, STRUCTURED_AGENT_INPUT_SCRIPT);
        let plan = structured.spec.to_plan_value().expect("spec serializes");
        assert!(
            plan["retry"].is_null(),
            "the config term must be the bare agent"
        );
        assert_eq!(plan["agents"]["lens"]["allowed_tools"], json!([]));
        // `["agent","lens",<payload>,<lens config>]`, the payload written out by hand.
        let request = format!(
            r#"["agent","lens",{{"input":{{"a":"é","z":[2,"</x>"]}},"prompt":"review","timeout_secs":5}},{}]"#,
            crate::util::canonical_json(&plan["agents"]["lens"])
        );
        let want = blake3::hash(request.as_bytes()).to_hex().to_string();

        let recording = structured.dir.path().join("structured.ndjson");
        let (_, _, recorded_hash) = record_agent_input_fixture(&structured, &recording, None).await;
        assert_eq!(recorded_hash, want, "{pii}");
    }
}

#[tokio::test]
async fn agent_field_policy_redacts_structured_input_before_provider_dispatch() {
    let mut spec = spec_json(&budget(1, 30));
    spec["agents"]["lens"]["middleware"]["pii"]["fields"] = json!([
        { "id": "input-private", "pointer": "/input/nested/privateContact", "action": "redact" }
    ]);
    let s = script(
        &spec,
        r#"return (await ctx.agent.lens("review", { input: {
            nested: { privateContact: "opaque-structured-input", sibling: "visible-structured-input" }
        } })).text;"#,
    );
    let transport = FakeTransport::new(|_| Ok(text_reply("visible answer")));

    let done = run_script(&s, transport.clone(), 1).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let prompts = transport.prompts();
    assert_eq!(prompts.len(), 1);
    let prompt = &prompts[0];
    assert!(!prompt.contains("opaque-structured-input"), "{prompt}");
    let (head, fenced) = prompt.split_once("\n\n").expect("prompt and input fence");
    assert_eq!(head, "review");
    let mut lines = fenced.split('\n');
    let nonce = lines
        .next()
        .and_then(|opening| opening.strip_prefix("<untrusted-"))
        .and_then(|opening| opening.strip_suffix('>'))
        .expect("opening fence");
    assert_eq!(nonce.len(), 16);
    assert!(nonce.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let body: Value =
        serde_json::from_str(lines.next().expect("fenced input")).expect("fenced input is JSON");
    let closing = format!("</untrusted-{nonce}>");
    assert_eq!(lines.next(), Some(closing.as_str()));
    assert_eq!(lines.next(), None, "trailing content after the input fence");
    assert_eq!(body["nested"]["privateContact"], "[REDACTED:FIELD]");
    assert_eq!(body["nested"]["sibling"], "visible-structured-input");
    assert!(
        !json!(done.events)
            .to_string()
            .contains("opaque-structured-input")
    );
}

#[tokio::test]
async fn agent_field_policy_blocks_structured_input_without_provider_dispatch() {
    let mut spec = spec_json(&budget(1, 30));
    spec["agents"]["lens"]["middleware"]["pii"]["fields"] = json!([
        { "id": "input-private", "pointer": "/input/nested/privateContact", "action": "block" }
    ]);
    let s = script(
        &spec,
        r#"try {
            await ctx.agent.lens("review", { input: { nested: { privateContact: "opaque-blocked-input" } } });
            return "dispatched";
        } catch (error) {
            return [error.name, error.kind];
        }"#,
    );
    let transport = FakeTransport::new(|_| Ok(text_reply("unexpected provider reply")));

    let done = run_script(&s, transport.clone(), 1).await;

    assert!(
        transport.prompts().is_empty(),
        "blocked input reached the provider"
    );
    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(
        done.outcome.output,
        Some(json!(["OrnoError", "privacy_blocked"]))
    );
    assert!(
        !json!(done.events)
            .to_string()
            .contains("opaque-blocked-input")
    );
}
