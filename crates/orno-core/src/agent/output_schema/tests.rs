use rstest::rstest;
use serde_json::{Value, json};

use super::{OutputContract, OutputSchema, Verdict};

fn contract_with(max_corrections: u8) -> OutputContract {
    let schema = json!({
        "type": "object",
        "properties": { "n": { "type": "integer" } },
        "required": ["n"],
    });
    OutputContract::new(OutputSchema::compile(&schema).unwrap(), max_corrections)
}

fn contract() -> OutputContract {
    contract_with(2)
}

#[rstest]
#[case::not_an_object(json!({ "type": "string" }), "type\": \"object\"")]
#[case::no_type(json!({ "properties": {} }), "type\": \"object\"")]
#[case::bad_keyword_value(json!({ "type": "object", "properties": 5 }), "not a valid JSON Schema")]
#[case::remote_ref(
    json!({ "type": "object", "properties": { "a": { "$ref": "https://example.invalid/s.json" } } }),
    "not a valid JSON Schema",
)]
fn rejects_unusable_schemas(#[case] schema: Value, #[case] expected: &str) {
    let Err(msg) = OutputSchema::compile(&schema) else {
        panic!("schema must be rejected: {schema}");
    };
    assert!(msg.contains(expected), "{msg}");
}

#[test]
fn valid_arguments_are_accepted_without_spending_a_correction() {
    let mut c = contract();
    assert_eq!(c.judge(&json!({ "n": 1 })), Verdict::Accepted);
    assert_eq!(c.judge(&json!({ "n": 2 })), Verdict::Accepted);
}

#[test]
fn third_rejection_of_any_kind_is_terminal() {
    let mut c = contract();
    assert!(matches!(c.judge(&json!({ "n": "x" })), Verdict::Retry(_)));
    assert!(matches!(c.missing_respond(), Verdict::Retry(_)));
    let Verdict::Exhausted(errors) = c.judge(&json!({})) else {
        panic!("third rejection must exhaust the budget");
    };
    assert!(errors.iter().any(|e| e.contains("required")), "{errors:?}");
}

#[rstest]
#[case::none_allowed(0)]
#[case::one_allowed(1)]
#[case::many_allowed(5)]
fn rejection_after_the_configured_corrections_is_terminal(#[case] max: u8) {
    let mut c = contract_with(max);
    for _ in 0..max {
        assert!(matches!(c.missing_respond(), Verdict::Retry(_)));
    }
    assert!(matches!(c.missing_respond(), Verdict::Exhausted(_)));
}

#[test]
fn violations_name_the_failing_path() {
    let mut c = contract();
    let Verdict::Retry(errors) = c.judge(&json!({ "n": "x" })) else {
        panic!("expected a retry");
    };
    assert!(errors[0].starts_with("/n:"), "{errors:?}");
}
