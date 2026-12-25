use super::*;
use serde_json::json;

#[test]
fn object_keys_sorted_alphabetically() {
    let v = json!({"b": 1, "a": 2, "c": 3});
    assert_eq!(canonical_json(&v), r#"{"a":2,"b":1,"c":3}"#);
}

#[test]
fn nested_object_keys_sorted_at_every_level() {
    let v = json!({"outer": {"z": 1, "a": 2}, "abc": {"y": [3, 1, 2]}});
    // Top-level: abc < outer; nested: a < z; arrays preserve order.
    assert_eq!(
        canonical_json(&v),
        r#"{"abc":{"y":[3,1,2]},"outer":{"a":2,"z":1}}"#,
    );
}

#[test]
fn arrays_preserve_element_order() {
    let v = json!([3, 1, 2, "x", null, true]);
    assert_eq!(canonical_json(&v), r#"[3,1,2,"x",null,true]"#);
}

#[test]
fn equivalent_objects_with_different_insertion_order_yield_same_canonical_form() {
    // The whole point of this utility: two payloads that mean the
    // same thing but were built with different key insertion orders
    // must hash to the same tape key.
    let a = json!({"foo": 1, "bar": 2, "baz": {"k": [1, 2]}});
    let b = json!({"baz": {"k": [1, 2]}, "bar": 2, "foo": 1});
    assert_eq!(canonical_json(&a), canonical_json(&b));
}

#[test]
fn string_escaping_matches_serde_json() {
    let v = json!({"msg": "line1\nline2\t\"quoted\""});
    // Compare against serde_json's own escape form for the value.
    let escaped = serde_json::to_string("line1\nline2\t\"quoted\"").unwrap();
    let expected = format!(r#"{{"msg":{escaped}}}"#);
    assert_eq!(canonical_json(&v), expected);
}

#[test]
fn null_bool_number_scalars_are_canonical() {
    assert_eq!(canonical_json(&json!(null)), "null");
    assert_eq!(canonical_json(&json!(true)), "true");
    assert_eq!(canonical_json(&json!(false)), "false");
    assert_eq!(canonical_json(&json!(42)), "42");
    assert_eq!(canonical_json(&json!(-1.5)), "-1.5");
}

#[test]
fn empty_object_and_array_are_minimal() {
    assert_eq!(canonical_json(&json!({})), "{}");
    assert_eq!(canonical_json(&json!([])), "[]");
}

#[test]
fn render_error_chain_walks_source_links() {
    let err = crate::error::NodeError::Execution {
        id: "digest".to_string(),
        source: Box::new(crate::error::AgentError::BudgetExceeded {
            kind: crate::events::BudgetKind::Tokens,
        }),
    };
    let rendered = render_error_chain(&err);
    assert!(rendered.contains("node `digest` failed"), "{rendered}");
    assert!(rendered.contains("agent exceeded budget"), "{rendered}");
    assert!(rendered.contains("Tokens"), "{rendered}");
}

#[test]
fn render_error_chain_handles_terminal_error() {
    let err = crate::error::AgentError::Cancelled;
    let rendered = render_error_chain(&err);
    assert!(rendered.contains("cancelled by the embedder"), "{rendered}");
    assert!(!rendered.ends_with(": "), "{rendered}");
}
