//! Redaction of plain text and JSON.

use super::*;

#[test]
fn noop_when_no_secrets() {
    // Default redactor holds no patterns; redaction must short-circuit
    // on the borrowed path so callers pay no allocation cost.
    let r = Redactor::default();
    assert!(matches!(
        r.redact("plain text"),
        Cow::Borrowed("plain text")
    ));
    assert!(r.is_noop());
}

#[test]
fn secret_registered_later_is_redacted_alongside_the_first() {
    let r = redactor_with(&[("a", "first-secret-value")]);
    r.register("late-token-value");
    assert_eq!(
        r.redact("first-secret-value and late-token-value"),
        "*** and ***"
    );
}

#[test]
fn registering_on_a_noop_redactor_activates_it() {
    let r = redactor_with(&[]);
    assert!(r.is_noop());
    r.register("late-token-value");
    assert!(!r.is_noop());
    assert_eq!(r.redact("x late-token-value y"), "x *** y");
}

#[test]
fn registered_secret_gets_its_encodings_and_empty_is_ignored() {
    let r = redactor_with(&[]);
    r.register("");
    assert!(r.is_noop(), "an empty secret must not register");
    r.register("late-token-value");
    let encoded = STANDARD.encode("late-token-value");
    assert_eq!(r.redact(&format!("auth {encoded}")), "auth ***");
}

#[test]
fn single_secret_replaced() {
    // Smoke test for the common path: one registered secret, one
    // occurrence in the haystack, replaced with the canonical marker.
    let r = redactor_with(&[("api_key", "supersecret")]);
    let out = r.redact("token=supersecret end").into_owned();
    assert_eq!(out, "token=*** end");
}

#[test]
fn multiple_secrets_replaced_in_one_pass() {
    // Decoded and escaped matches share source offsets. Disjoint spans
    // keep separate markers when the rendered joins are safe.
    let r = redactor_with(&[("a", "alpha"), ("b", "bravo"), ("c", "charlie")]);
    let out = r.redact("alpha then bravo then charlie done").into_owned();
    assert_eq!(out, "*** then *** then *** done");
}

#[test]
fn longer_secret_wins_over_substring() {
    // A secret nested inside a longer one merges into the longer span,
    // so the output carries one marker, not two adjacent ones.
    let r = redactor_with(&[("short", "api"), ("long", "api_key_secret")]);
    let out = r.redact("see api_key_secret here").into_owned();
    assert_eq!(out, "see *** here");
    assert_eq!(out.matches("***").count(), 1);
}

#[rstest]
#[case::shared_middle("abcXYZ123", "XYZ123def", "key=abcXYZ123def;", "key=***;")]
#[case::second_starts_first("XYZ123def", "abcXYZ123", "key=abcXYZ123def;", "key=***;")]
#[case::adjacent_stay_separate("abcXYZ123", "def456ghi", "abcXYZ123def456ghi", "******")]
fn overlapping_secrets_leave_no_fragment(
    #[case] first: &str,
    #[case] second: &str,
    #[case] input: &str,
    #[case] expected: &str,
) {
    let out = redactor_with(&[("a", first), ("b", second)])
        .redact(input)
        .into_owned();
    assert_eq!(out, expected);
}

#[test]
fn redact_capped_extends_cut_over_overlapping_secrets() {
    let r = redactor_with(&[("a", "abcXYZ123"), ("b", "XYZ123def")]);
    let out = r.redact_capped("0123abcXYZ123def tail", 6);
    assert_eq!(out, "0123**");
}

#[test]
fn secret_not_in_string_returns_borrowed() {
    // When the haystack does not contain any registered secret the
    // redactor must return `Cow::Borrowed`. Allocating a fresh String
    // for every clean payload would defeat the no-op fast path.
    let r = redactor_with(&[("k", "supersecret")]);
    let result = r.redact("nothing sensitive here");
    assert!(matches!(result, Cow::Borrowed(_)));
}

#[test]
fn json_redaction_redacts_string_leaves() {
    // Recursive JSON walk: only string leaves are rewritten. Numbers,
    // booleans, and nulls cannot carry a secret by themselves so they
    // must pass through bit-for-bit.
    let r = redactor_with(&[("k", "topsecret")]);
    let mut out = json!({
        "field": "leak topsecret here",
        "count": 42,
        "flag": true,
        "missing": null,
    });
    r.redact_json(&mut out);
    assert_eq!(out["field"], json!("leak *** here"));
    assert_eq!(out["count"], json!(42));
    assert_eq!(out["flag"], json!(true));
    assert_eq!(out["missing"], json!(null));
}

#[test]
fn empty_secret_value_not_registered() {
    // Empty-valued secrets would match every zero-width position in
    // the haystack — strictly worse than no redaction. The constructor
    // must drop them so the resulting redactor is a no-op.
    let r = redactor_with(&[("blank", "")]);
    assert!(r.is_noop());
}

#[test]
fn repeated_secret_in_string_replaces_all_occurrences() {
    // The Aho-Corasick scan walks the haystack to the end, so a secret
    // that appears multiple times in one string must be redacted at
    // every position — not just the first match.
    let r = redactor_with(&[("k", "secret")]);
    let out = r.redact("token=secret and secret again").into_owned();
    assert_eq!(out, "token=*** and *** again");
}

#[test]
fn redact_json_handles_nested_objects_and_arrays() {
    // Recursive walk must descend into nested objects and arrays without
    // collapsing structure or rewriting non-string leaves. Numbers and
    // booleans flow through unchanged; only string leaves get the
    // redaction marker.
    let r = redactor_with(&[("k", "topsecret")]);
    let mut out = json!({
        "outer": { "inner": "topsecret" },
        "list": ["topsecret", 42, true],
    });
    r.redact_json(&mut out);
    assert_eq!(out["outer"]["inner"], json!("***"));
    assert_eq!(out["list"][0], json!("***"));
    assert_eq!(out["list"][1], json!(42));
    assert_eq!(out["list"][2], json!(true));
}

#[test]
fn redact_json_redacts_object_keys() {
    let r = redactor_with(&[("k", "topsecret")]);
    let mut v = json!({"topsecret": 1, "ok": {"topsecret": "x"}});
    r.redact_json(&mut v);
    assert_eq!(v, json!({"***": 1, "ok": {"***": "x"}}));
}

#[test]
fn redact_bounded_redacts_secret_straddling_the_cut() {
    let r = redactor_with(&[("k", "supersecretvalue")]);
    let input = "0123456789supersecretvalue";
    // A 10-byte tail window would start mid-secret ("ecretvalue").
    let tail = r.redact_bounded(input, 10, Keep::Tail);
    assert!(!tail.contains("ecretvalue"), "{tail}");
    let head = r.redact_bounded(input, 18, Keep::Head);
    assert!(!head.contains("supersecret"), "{head}");
}

#[rstest]
#[case::shrinkage_cannot_pull_tail_in("SECRETVALUESECRETVALUESECRETVAL", 20, "******")]
#[case::secret_straddling_cap("abcdeSECRETVALUEtail", 10, "abcde***")]
#[case::secret_starting_at_cap("0123456789SECRETVALUE", 10, "0123456789")]
fn redact_capped_drops_bytes_past_cap_before_redacting(
    #[case] input: &str,
    #[case] cap: usize,
    #[case] expected: &str,
) {
    let out = redactor_with(&[("k", "SECRETVALUE")]).redact_capped(input, cap);
    assert_eq!(out, expected);
    assert!(out.len() <= cap, "{out}");
}

#[test]
fn redact_capped_without_secrets_floors_to_a_char_boundary() {
    let out = Redactor::default().redact_capped(&"é".repeat(8), 5);
    assert_eq!(out, "éé");
}

#[test]
fn redact_capped_bounds_marker_longer_than_short_secret() {
    let out = redactor_with(&[("k", "ab")]).redact_capped("ab", 2);
    assert!(out.len() <= 2, "{out}");
    assert!(!out.contains("ab"), "{out}");
}

#[test]
fn max_secret_len_covers_derived_patterns() {
    assert_eq!(Redactor::default().max_secret_len(), 0);
    // Hex of the 11-byte secret is 22 bytes, the longest registered form.
    assert_eq!(redactor_with(&[("k", "SECRETVALUE")]).max_secret_len(), 22);
}

#[test]
fn redaction_snapshot_redact_and_truncate_excerpt_work_without_script_feature() {
    let r = redactor_with(&[("k", "supersecretvalue")]);
    r.with_snapshot(|snapshot| {
        let clean = snapshot.redact("plain diagnostic");
        assert!(matches!(clean, Cow::Borrowed("plain diagnostic")));
        let scrubbed = snapshot.redact("leak=supersecretvalue!");
        assert_eq!(scrubbed, "leak=***!");
    });

    assert_eq!(truncate_excerpt("hello", 10), "hello");
    let ascii = truncate_excerpt("abcdefghij", 6);
    assert_eq!(ascii, "abc…");
    assert!(ascii.len() <= 6);

    let utf8 = truncate_excerpt("éééé", 6);
    assert_eq!(utf8, "é…");
    assert!(utf8.len() <= 6);

    let tiny = truncate_excerpt("éé", 2);
    assert_eq!(tiny, "é");
    assert!(tiny.len() <= 2);
}
