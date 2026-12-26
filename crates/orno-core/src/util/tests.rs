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

#[test]
fn json_scan_matches_structured_copy_and_same_shape() {
    use super::json_scan::{matches_structured_copy, same_json_shape};

    assert!(matches_structured_copy(
        r#"{"a": 1.0e2, "b": [-0.0, 2.50, true, null, "hi"]}"#,
        &json!({"a": 100.0, "b": [0.0, 2.5, true, null, "hi"]})
    ));
    assert!(matches_structured_copy("-1.5e-1", &json!(-0.15)));
    assert!(!matches_structured_copy("not-a-number", &json!(1)));
    assert!(!matches_structured_copy(
        r#"{"a": 1}"#,
        &json!({"a": 1, "b": 2})
    ));
    assert!(!matches_structured_copy("[1]", &json!([1, 2])));

    assert!(same_json_shape(
        &json!({"k": [1, "a", true, null]}),
        &json!({"k": [2, "b", false, null]})
    ));
    assert!(!same_json_shape(&json!({"k": 1}), &json!({"k": "1"})));
    assert!(!same_json_shape(&json!([1]), &json!([1, 2])));
}

#[test]
fn scan_json_documents_enforces_strict_mode_and_budget() {
    use super::json_scan::{JsonScanError, scan_json_documents, scan_prefix};

    let mut seen = Vec::new();
    let stopped = scan_json_documents(
        "error: {\"ok\": true, \"n\": -1, \"u\": 2, \"f\": 1.5, \"z\": null, \"a\": [1]}\nprose {\"x\": 1} tail",
        true,
        |doc| {
            seen.push(doc.value);
            false
        },
    )
    .expect("scan ok");
    assert!(!stopped);
    assert_eq!(seen.len(), 2);

    assert_eq!(
        scan_json_documents("{\"a\":1}\n{\"b\":2}", true, |_| true),
        Ok(true)
    );
    assert_eq!(
        scan_json_documents("prefix {\"a\":1} suffix", true, |_| true),
        Ok(true)
    );
    assert_eq!(
        scan_json_documents(r#"{"a":1,"a":2}"#, true, |_| false),
        Err(JsonScanError::Malformed)
    );
    assert_eq!(
        scan_json_documents(r#"{"a":1,"a":2}"#, false, |_| false),
        Ok(false)
    );

    let huge = "1e9999\nprose [1e9999] end";
    assert_eq!(
        scan_json_documents(huge, true, |_| false),
        Err(JsonScanError::Malformed)
    );
    assert_eq!(scan_json_documents(huge, false, |_| false), Ok(false));
    assert_eq!(
        scan_json_documents("prose [1e9999]", true, |_| false),
        Err(JsonScanError::Malformed)
    );
    assert_eq!(
        scan_json_documents("prose [1e9999]", false, |_| false),
        Ok(false)
    );

    let mut budget = 3usize;
    assert_eq!(
        scan_prefix::<serde_json::Value>(r#"{"hello":"world"}"#, &mut budget),
        Err(JsonScanError::Limit)
    );
}
