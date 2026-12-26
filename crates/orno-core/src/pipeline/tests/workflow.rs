//! The workflow name of a plan.

use super::*;
use crate::error::PipelineError;
use crate::pipeline::ValidationOptions;

const WORKFLOW_RULE: &str = "workflow must be 1-128 characters of A-Z a-z 0-9 . _ : / -";

fn plan_with(workflow: Value) -> Value {
    let mut plan = spec(json!({ "a": agent(&[]) }), json!({}));
    plan["workflow"] = workflow;
    plan
}

#[test]
fn workflow_accepts_valid_names() {
    for name in ["release/v3:build-1.0_a".to_owned(), "a".repeat(128)] {
        let spec = check(plan_with(json!(name))).expect("valid workflow name");
        let value = spec.to_plan_value().expect("plan value");
        assert_eq!(value["workflow"], json!(name));
        check(value).expect("round trip validates");
    }

    let spec = check(plan_with(Value::Null)).expect("null means absent");
    let value = spec.to_plan_value().expect("plan value");
    assert!(value.get("workflow").is_none(), "{value}");
}

#[test]
fn workflow_rejects_invalid_names_without_echoing() {
    for name in [
        String::new(),
        "a".repeat(129),
        "bad name".into(),
        "é".into(),
    ] {
        let error = PipelineSpec::from_plan_value(plan_with(json!(name)), &[])
            .expect_err("invalid workflow name");
        assert!(matches!(error, PipelineError::Validation(_)), "{error:?}");
        let text = error.to_string();
        assert!(text.contains(WORKFLOW_RULE), "{text}");
        if !name.is_empty() {
            assert!(!text.contains(&name), "{text}");
        }
    }
}

#[test]
fn workflow_type_errors_never_echo_the_value() {
    let options = [
        ValidationOptions::default(),
        ValidationOptions::default().with_masked_schema_errors(),
    ];
    for options in &options {
        for value in [json!(917_531), json!({ "k": "canary-flow" })] {
            let error = PipelineSpec::from_plan_value_with(plan_with(value), &[], options)
                .expect_err("workflow must be a string");
            assert!(matches!(error, PipelineError::Validation(_)), "{error:?}");
            let text = error.to_string();
            assert!(
                text.contains("workflow") && text.contains("is not of type"),
                "{text}"
            );
            assert!(
                !text.contains("917531") && !text.contains("canary-flow"),
                "{text}"
            );
        }
    }
}

#[cfg(feature = "script")]
#[test]
fn workflow_does_not_change_policy_digest() {
    use crate::execution::TapeHeader;

    let mut plain = spec(json!({ "a": agent(&[]) }), json!({}));
    plain["middleware"]["pii"] = json!({
        "recognizers": [{ "kind": "email", "id": "contact", "action": "redact" }]
    });
    let mut named = plain.clone();
    named["workflow"] = json!("w");

    let plain = TapeHeader::policy_digest(&check(plain).expect("plain plan"));
    let named = TapeHeader::policy_digest(&check(named).expect("named plan"));

    assert!(plain.is_some(), "pii makes a digest");
    assert_eq!(plain, named);
}
