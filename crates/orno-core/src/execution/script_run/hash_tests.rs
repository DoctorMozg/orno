//! Agent request hashes against literal canonical requests, so record
//! and replay code cannot agree on the same mistake.

use serde_json::{Value, json};

use super::driver::Driver;
use super::tests::{budget, fixture_id, spec_json};
use super::*;
use crate::events::InMemorySink;
use crate::script::{CallRequest, HostKind};
use crate::util::canonical_json;

const TAG: &str = "untrusted-0123456789abcdef";
const INPUT: &str = r#"{"z":[2,"</x>"],"a":"é"}"#;

fn plan(pii: Option<Value>) -> Value {
    let mut plan = spec_json(&budget(1, 30));
    if let Some(pii) = pii {
        plan["agents"]["lens"]["middleware"]["pii"] = pii;
    }
    plan
}

fn secret_field_pii() -> Value {
    json!({ "fields": [{ "id": "secret", "pointer": "/input/secret", "action": "redact" }] })
}

fn fenced(prompt: &str, tag: &str, input: &str) -> String {
    format!("{prompt}\n\n<{tag}>\n{input}\n</{tag}>")
}

/// An agent call as the VM builds it: the rendered prompt plus its structured input.
fn agent_call(prompt: &str, tag: &str, input: &str, inspectable: bool) -> HostCall {
    let (replies, _) = tokio::sync::mpsc::unbounded_channel();
    let request = CallRequest {
        kind: HostKind::Agent,
        name: "lens".into(),
        seq: 1,
        payload: json!({ "prompt": fenced(prompt, tag, input), "timeout_secs": 5 }),
        metadata: CallMetadata::default(),
    };
    let mut call = HostCall::external(fixture_id(1), request, replies).expect("agent call");
    call.agent_input = Some(Box::new(
        serde_json::from_value(json!({
            "json": input, "inspectable": inspectable, "tag": tag, "prompt": prompt,
        }))
        .expect("agent input"),
    ));
    call
}

fn hash(plan: &Value, call: &HostCall) -> String {
    let runner = ScriptRunner::new(
        Arc::new(InMemorySink::new()),
        Arc::new(NodeRegistry::new()),
        Arc::new(Redactor::default()),
        RunnerConfig::default(),
    );
    let inputs = ScriptRunInputs {
        run_id: "run_hash".into(),
        spec: Arc::new(PipelineSpec::from_plan_value(plan.clone(), &[]).expect("hash plan")),
        env: BTreeMap::new(),
        clock_ms: 0.0,
        plan_value: plan.clone(),
        tape: ScriptTape::default(),
        started_at: Instant::now(),
    };
    let driver = Driver::new(&runner, &inputs);
    let policy = driver.env.guard.policy(call);
    let input = driver.env.prepare_agent_input(call, &policy);
    driver.env.identity.request_hash(call, input.as_ref())
}

/// The digest of `["agent","lens",<payload>,<lens config>]`, written out by hand.
fn literal_hash(plan: &Value, canonical_payload: &str) -> String {
    let request = format!(
        r#"["agent","lens",{canonical_payload},{}]"#,
        canonical_json(&plan["agents"]["lens"])
    );
    blake3::hash(request.as_bytes()).to_hex().to_string()
}

#[test]
fn structured_hash_matches_literal_canonical_request() {
    let plan = plan(None);
    assert!(
        plan["retry"].is_null(),
        "the config term must be the bare agent"
    );
    assert_eq!(plan["agents"]["lens"]["allowed_tools"], json!([]));

    let got = hash(&plan, &agent_call("review", TAG, INPUT, true));

    let want = literal_hash(
        &plan,
        r#"{"input":{"a":"é","z":[2,"</x>"]},"prompt":"review","timeout_secs":5}"#,
    );
    assert_eq!(got, want);
}

#[test]
fn pii_hash_uses_first_admitted_input() {
    let plan = plan(Some(secret_field_pii()));
    let call = |secret: &str, name: &str| {
        let input = json!({ "secret": secret, "name": name }).to_string();
        agent_call("review", TAG, &input, true)
    };

    let first = hash(&plan, &call("opaque-1", "n"));

    assert_eq!(
        first,
        literal_hash(
            &plan,
            r#"{"input":{"name":"n","secret":"[REDACTED:FIELD]"},"prompt":"review","timeout_secs":5}"#,
        )
    );
    assert_eq!(first, hash(&plan, &call("opaque-2", "n")));
    assert_ne!(first, hash(&plan, &call("opaque-1", "m")));
}

#[test]
fn raw_whole_floats_hash_as_integers() {
    let plan = plan(None);
    let whole_float = hash(&plan, &agent_call("review", TAG, r#"{"n":1.0}"#, true));

    assert_eq!(
        whole_float,
        literal_hash(
            &plan,
            r#"{"input":{"n":1},"prompt":"review","timeout_secs":5}"#
        )
    );
    assert_eq!(
        whole_float,
        hash(&plan, &agent_call("review", TAG, r#"{"n":1}"#, true))
    );
    assert_ne!(
        whole_float,
        hash(&plan, &agent_call("review", TAG, r#"{"n":1.5}"#, true))
    );
}

#[test]
fn whole_floats_inside_arrays_hash_as_integers() {
    let plan = plan(None);
    let listed = hash(
        &plan,
        &agent_call("review", TAG, r#"{"n":[1.0,2.5]}"#, true),
    );

    assert_eq!(
        listed,
        literal_hash(
            &plan,
            r#"{"input":{"n":[1,2.5]},"prompt":"review","timeout_secs":5}"#
        )
    );
}

#[test]
fn whole_float_normalization_stops_at_two_to_the_53() {
    let plan = plan(None);
    let input_hash = |input: &str| hash(&plan, &agent_call("review", TAG, input, true));

    assert_eq!(
        input_hash(r#"{"n":9007199254740992.0}"#),
        literal_hash(
            &plan,
            r#"{"input":{"n":9007199254740992},"prompt":"review","timeout_secs":5}"#
        )
    );
    assert_eq!(
        input_hash(r#"{"n":-9007199254740992.0}"#),
        input_hash(r#"{"n":-9007199254740992}"#)
    );
    assert_eq!(input_hash(r#"{"n":-0.0}"#), input_hash(r#"{"n":0}"#));
    assert_ne!(
        input_hash(r#"{"n":9007199254740994.0}"#),
        input_hash(r#"{"n":9007199254740994}"#)
    );
    // A saturating integer cast would make these collide.
    assert_ne!(
        input_hash(r#"{"n":1e300}"#),
        input_hash(r#"{"n":9223372036854775807}"#)
    );
}

#[test]
fn hash_ignores_fence_tag_and_key_order() {
    let plan = plan(None);
    let low = "untrusted-0000000000000001";
    let high = "untrusted-fffffffffffffffe";

    assert_eq!(
        hash(&plan, &agent_call("review", low, INPUT, true)),
        hash(&plan, &agent_call("review", high, INPUT, true))
    );
    assert_eq!(
        hash(&plan, &agent_call("review", TAG, r#"{"a":1,"b":2}"#, true)),
        hash(&plan, &agent_call("review", TAG, r#"{"b":2,"a":1}"#, true))
    );
}

#[test]
fn hash_tracks_prompt_and_input() {
    let plan = plan(None);
    let input_a = r#"{"a":1}"#;

    assert_ne!(
        hash(&plan, &agent_call("a", TAG, input_a, true)),
        hash(&plan, &agent_call("b", TAG, input_a, true))
    );
    assert_ne!(
        hash(&plan, &agent_call("review", TAG, r#"{"a":2}"#, true)),
        hash(&plan, &agent_call("review", TAG, input_a, true))
    );
}

#[test]
fn refused_input_hashes_unfenced_prompt() {
    let plan = plan(Some(secret_field_pii()));

    let got = hash(&plan, &agent_call("review", TAG, INPUT, false));

    assert_eq!(
        got,
        literal_hash(
            &plan,
            r#"{"input_refused":true,"prompt":"review","timeout_secs":5}"#
        )
    );
}

#[test]
fn uninspectable_input_keeps_rendered_prompt() {
    let plan = plan(None);
    let other = "untrusted-fffffffffffffffe";
    let rendered = |tag| {
        let prompt = serde_json::to_string(&fenced("review", tag, INPUT)).expect("prompt JSON");
        literal_hash(&plan, &format!(r#"{{"prompt":{prompt},"timeout_secs":5}}"#))
    };

    let first = hash(&plan, &agent_call("review", TAG, INPUT, false));
    let second = hash(&plan, &agent_call("review", other, INPUT, false));

    assert_eq!(first, rendered(TAG));
    assert_eq!(second, rendered(other));
    assert_ne!(first, second);
}

#[test]
fn a_json_string_input_hashes_as_its_value() {
    let plan = plan(None);

    let got = hash(&plan, &agent_call("review", TAG, r#""x""#, true));

    assert_eq!(
        got,
        literal_hash(&plan, r#"{"input":"x","prompt":"review","timeout_secs":5}"#)
    );
}

#[test]
fn unparsable_input_without_pii_hashes_its_raw_text() {
    let plan = plan(None);

    let got = hash(&plan, &agent_call("review", TAG, "{", true));

    assert_eq!(
        got,
        literal_hash(
            &plan,
            r#"{"input_text":"{","prompt":"review","timeout_secs":5}"#
        )
    );
}

#[test]
fn unparsable_input_with_pii_hashes_as_refused() {
    let plan = plan(Some(secret_field_pii()));

    let got = hash(&plan, &agent_call("review", TAG, "{", true));

    assert_eq!(
        got,
        literal_hash(
            &plan,
            r#"{"input_refused":true,"prompt":"review","timeout_secs":5}"#
        )
    );
}

fn regex_pii(pattern: &str) -> Value {
    json!({ "recognizers": [
        { "kind": "regex", "id": "tag", "action": "redact", "pattern": pattern }
    ] })
}

/// The prompt the agent would receive after both privacy passes.
fn admitted_prompt(plan: &Value, call: &HostCall) -> String {
    let runner = ScriptRunner::new(
        Arc::new(InMemorySink::new()),
        Arc::new(NodeRegistry::new()),
        Arc::new(Redactor::default()),
        RunnerConfig::default(),
    );
    let inputs = ScriptRunInputs {
        run_id: "run_hash".into(),
        spec: Arc::new(PipelineSpec::from_plan_value(plan.clone(), &[]).expect("hash plan")),
        env: BTreeMap::new(),
        clock_ms: 0.0,
        plan_value: plan.clone(),
        tape: ScriptTape::default(),
        started_at: Instant::now(),
    };
    let driver = Driver::new(&runner, &inputs);
    let policy = driver.env.guard.policy(call);
    match driver.env.prepare_agent_input(call, &policy) {
        Some(Ok(input)) => input.prompt,
        other => panic!("structured input is admitted: {:?}", other.map(Result::err)),
    }
}

#[test]
fn rendered_prompt_redaction_separates_requests_with_one_affected_tag() {
    // Matches TAG's fence only; neither the prompt nor the input holds it.
    let plan = plan(Some(regex_pii("untrusted-0123")));
    let other = "untrusted-fffffffffffffffe";
    let affected = agent_call("review", TAG, INPUT, true);
    let untouched = agent_call("review", other, INPUT, true);

    assert_eq!(
        admitted_prompt(&plan, &affected),
        fenced("review", "[REDACTED:REGEX]456789abcdef", INPUT)
    );
    assert_eq!(
        admitted_prompt(&plan, &untouched),
        fenced("review", other, INPUT)
    );
    assert_ne!(hash(&plan, &affected), hash(&plan, &untouched));
}

#[test]
fn rendered_prompts_left_alone_by_privacy_stay_nonce_independent() {
    let low = "untrusted-0000000000000001";
    let high = "untrusted-fffffffffffffffe";
    // An inert recognizer, and a field rule that changes only the first pass.
    for pii in [regex_pii("never-in-this-prompt"), secret_field_pii()] {
        let plan = plan(Some(pii));
        let input = r#"{"secret":"opaque","name":"n"}"#;
        let first = agent_call("review", low, input, true);
        let second = agent_call("review", high, input, true);
        let admitted = admitted_prompt(&plan, &first);
        assert!(admitted.contains(low), "{admitted}");
        assert!(!admitted.contains("[REDACTED:REGEX]"), "{admitted}");

        assert_eq!(hash(&plan, &first), hash(&plan, &second), "{admitted}");
    }
}

#[test]
fn rendered_prompt_redaction_normalizes_fence_tag_across_random_tags() {
    let plan = plan(Some(regex_pii(r"\b\d{16}\b")));
    let input = r#"{"card":4111111111111111}"#;
    let first_tag = "untrusted-01j9abcdef012345";
    let second_tag = "untrusted-fedcba9876543210";
    let first = agent_call("review", first_tag, input, true);
    let second = agent_call("review", second_tag, input, true);

    assert_eq!(
        admitted_prompt(&plan, &first),
        fenced("review", first_tag, r#"{"card":[REDACTED:REGEX]}"#)
    );
    assert_eq!(
        admitted_prompt(&plan, &second),
        fenced("review", second_tag, r#"{"card":[REDACTED:REGEX]}"#)
    );

    let normalized = serde_json::to_string(&fenced(
        "review",
        "untrusted-fence",
        r#"{"card":[REDACTED:REGEX]}"#,
    ))
    .expect("normalized prompt JSON");
    let oracle = literal_hash(
        &plan,
        &format!(
            r#"{{"input":{{"card":4111111111111111}},"prompt":"review","rendered_prompt":{normalized},"timeout_secs":5}}"#
        ),
    );

    assert_eq!(hash(&plan, &first), hash(&plan, &second));
    assert_eq!(hash(&plan, &first), oracle);
}

#[test]
fn rendered_prompt_redaction_equal_when_both_tags_are_identically_redacted() {
    let plan = plan(Some(regex_pii("untrusted-[0-9a-f]{16}")));
    let low = "untrusted-0000000000000001";
    let high = "untrusted-fffffffffffffffe";
    let first = agent_call("review", low, INPUT, true);
    let second = agent_call("review", high, INPUT, true);

    let expected = fenced("review", "[REDACTED:REGEX]", INPUT);
    assert_eq!(admitted_prompt(&plan, &first), expected);
    assert_eq!(admitted_prompt(&plan, &second), expected);
    assert_eq!(hash(&plan, &first), hash(&plan, &second));
}

#[test]
fn rendered_prompt_redaction_still_separates_two_tags_mutated_with_different_suffixes() {
    let plan = plan(Some(regex_pii("untrusted-")));
    let low = "untrusted-0000000000000001";
    let high = "untrusted-fffffffffffffffe";
    let first = agent_call("review", low, INPUT, true);
    let second = agent_call("review", high, INPUT, true);

    assert_eq!(
        admitted_prompt(&plan, &first),
        fenced("review", "[REDACTED:REGEX]0000000000000001", INPUT)
    );
    assert_eq!(
        admitted_prompt(&plan, &second),
        fenced("review", "[REDACTED:REGEX]fffffffffffffffe", INPUT)
    );
    assert_ne!(hash(&plan, &first), hash(&plan, &second));
}
