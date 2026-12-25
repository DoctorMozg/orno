//! Markers and renamed keys must not form a secret.

use super::*;

#[test]
fn dense_patterns_leave_clean_text_and_a_safe_marker_intact() {
    let dense: String = (0x2580..=0x25ff)
        .chain(0x4e00..=0x9fff)
        .filter_map(char::from_u32)
        .collect();
    let redactor = Arc::new(redactor_with(&[
        ("dense", &dense),
        ("unused", "unused*value"),
        ("raw", "placeholder"),
    ]));
    assert_delta_redaction(&redactor, &["clean ", "placeholder"], "clean ***");
}

#[test]
fn truncation_does_not_insert_a_registered_value() {
    let redactor = redactor_with(&[("ellipsis", "…"), ("edge", "…tail")]);
    assert_eq!(
        redactor.redact_bounded("before tail", 7, Keep::Tail),
        "tail"
    );
    assert_eq!(
        redactor.redact_bounded("before tail", 7, Keep::Head),
        "befo"
    );
}

#[test]
fn a_numeric_key_suffix_cannot_form_a_registered_value() {
    let redactor = redactor_with(&[("key", "placeholder"), ("edge", "***#2")]);
    let encoded = STANDARD.encode("placeholder");
    let mut value = json!({"placeholder": 1, (encoded): 2});
    redactor.redact_json(&mut value);
    assert_eq!(value.as_object().unwrap().len(), 2);
    assert!(value.get("***").is_some());
    assert!(value.get("***#3").is_some());
}

#[test]
fn a_key_collision_tries_beyond_matcher_rejected_suffixes() {
    let redactor = redactor_with(&[
        ("key", "placeholder"),
        ("edge2", "***#2"),
        ("edge3", "***#3"),
    ]);
    let mut value = json!({"***": 1, "placeholder": 2});
    redactor.redact_json(&mut value);
    assert_eq!(value, json!({"***": 1, "***#4": 2}));
}

#[test]
fn a_key_collision_can_skip_many_unsafe_numeric_suffixes() {
    let patterns = ('0'..='8')
        .map(|digit| digit.to_string())
        .chain(["placeholder".into()]);
    let redactor = Redactor::from_values(patterns.collect());
    let mut value = json!({"***": 1, "***#9": 2, "***#99": 3, "placeholder": 4});
    redactor.redact_json(&mut value);
    assert_eq!(
        value,
        json!({"***": 1, "***#9": 2, "***#99": 3, "***#999": 4})
    );
}

#[test]
fn a_key_collision_keeps_a_field_beyond_the_integer_range() {
    let patterns = ('0'..='8')
        .map(|digit| digit.to_string())
        .chain(["placeholder".into()]);
    let redactor = Redactor::from_values(patterns.collect());
    let occupied: Map<String, Value> = std::iter::once(("***".into(), json!("original")))
        .chain((1..=19).map(|width| (format!("***#{}", "9".repeat(width)), json!(width))))
        .collect();
    let mut entries = occupied.clone();
    entries.insert("placeholder".into(), json!("preserve this"));
    let mut value = Value::Object(entries);

    redactor.redact_json(&mut value);

    let mut expected = occupied;
    expected.insert(format!("***#{}", "9".repeat(20)), json!("preserve this"));
    assert_eq!(value, Value::Object(expected));
}

/// The rendered output must contain no registered value.
fn assert_no_secret_formed(out: &str, secrets: &[&str]) {
    for secret in secrets {
        assert!(!out.contains(secret), "{out:?} holds {secret:?}");
    }
}

#[rstest]
#[case::marker_completes_a_secret(&["placeholder", "***fake-token-suffix"], "placeholderfake-token-suffix", ("", ""))]
#[case::marker_completes_a_secret_in_text(&["placeholder", "***fake-token-suffix"], "a placeholderfake-token-suffix b", ("a ", " b"))]
#[case::marker_inside_a_secret(&["tok", "x***y"], "say 🍎 xtoky now 東京", ("say 🍎 ", " now 東京"))]
#[case::marker_is_a_secret(&["***", "real-secret"], "a *** real-secret b", ("a ", " b"))]
#[case::secret_inside_the_marker(&["**", "real-secret"], "a**b real-secret z", ("a", " z"))]
#[case::left_edge(&["left***", "placeholder"], "a leftplaceholder b", ("a ", " b"))]
#[case::adjacent_markers(&["******", "alpha", "bravo"], "a alphabravo b", ("a ", " b"))]
#[case::json_escaped_edge(&["***\"suffix", "placeholder"], r#"a placeholder\"suffix b"#, ("a ", " b"))]
#[case::marker_before_escaped_quote(&[r#"***\"suffix"#, "placeholder"], r#"a placeholder"suffix b"#, ("a ", " b"))]
#[case::marker_after_escaped_control(&[r"0001***", "placeholder"], "a \u{1}placeholder b", ("a ", " b"))]
#[case::escaped_input_without_marker(&[r"u0001suffix"], "a \u{1}suffix b", ("a ", " b"))]
#[case::omission_forms_another_secret(&["***", "xhello", "placeholder"], "a xplaceholderhello b", ("a ", " b"))]
fn the_marker_never_forms_a_registered_secret(
    #[case] secrets: &[&str],
    #[case] input: &str,
    #[case] edges: (&str, &str),
) {
    let named: BTreeMap<_, _> = secrets
        .iter()
        .enumerate()
        .map(|(idx, value)| (format!("s{idx}"), (*value).to_owned()))
        .collect();
    let redactor = Arc::new(Redactor::new(&named));
    let whole = redactor.redact(input).into_owned();
    assert_no_secret_formed(&whole, secrets);
    let encoded = serde_json::to_string(&whole).unwrap();
    assert_no_secret_formed(&encoded[1..encoded.len() - 1], secrets);
    assert!(redactor.current().secret_spans(&whole, 0).is_empty());
    assert!(
        whole.starts_with(edges.0) && whole.ends_with(edges.1),
        "{whole:?}"
    );
    assert_eq!(redactor.redact(&whole), whole, "redaction must be stable");
    for first in (0..=input.len()).filter(|&cut| input.is_char_boundary(cut)) {
        for second in (first..=input.len()).filter(|&cut| input.is_char_boundary(cut)) {
            let chunks = [&input[..first], &input[first..second], &input[second..]];
            assert_delta_redaction(&redactor, &chunks, &whole);
        }
    }
    let mut chunks = Vec::new();
    let mut start = 0;
    for (end, _) in input.char_indices().skip(3).step_by(3) {
        chunks.push(&input[start..end]);
        start = end;
    }
    chunks.push(&input[start..]);
    assert_delta_redaction(&redactor, &chunks, &whole);
}

#[test]
fn colliding_redacted_keys_are_both_kept() {
    let r = redactor_with(&[("k", "hunter2")]);
    // `aHVudGVyMg==` is base64 of the secret, so both keys redact to `***`.
    let mut v = json!({"hunter2": 1, "aHVudGVyMg==": 2});
    r.redact_json(&mut v);

    let map = v.as_object().expect("object");
    let mut keys: Vec<&str> = map.keys().map(String::as_str).collect();
    keys.sort_unstable();
    assert_eq!(keys, ["***", "***#2"], "{v}");
    let mut values: Vec<i64> = map.values().filter_map(Value::as_i64).collect();
    values.sort_unstable();
    assert_eq!(values, [1, 2], "{v}");
}
