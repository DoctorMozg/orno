use std::collections::BTreeMap;

use crate::events::Redactor;
use crate::util::json_scan::JsonScanError;

use super::mcp_json::{
    apply_compact_edits, check_json_cap, check_rendered_json, scan_error_decision,
    verify_rendered_json,
};
use super::{BlockReason, Disposition, FieldRule, PiiSettings, PrivacyAction, Recognizer};

fn email_pii(action: PrivacyAction) -> PiiSettings {
    PiiSettings {
        recognizers: vec![Recognizer::Email {
            id: "email".into(),
            action,
        }],
        fields: vec![FieldRule {
            id: "secret_field".into(),
            pointer: "/secret".into(),
            action,
        }],
        ..PiiSettings::default()
    }
}

#[test]
fn apply_compact_edits_handles_nested_edits_and_refuses_mismatches() {
    let original =
        "head {\n  \"a\": \"user@example.test\",\n  \"arr\": [\"user@example.test\", 1]\n} tail";
    let compact = r#"head {"a":"user@example.test","arr":["user@example.test",1]} tail"#;
    let checked = r#"head {"a":"[REDACTED:EMAIL]","arr":["[REDACTED:EMAIL]",1]} tail"#;

    let edited = apply_compact_edits(original, compact, checked).expect("applies edits");
    assert_eq!(
        edited,
        "head {\n  \"a\": \"[REDACTED:EMAIL]\",\n  \"arr\": [\"[REDACTED:EMAIL]\", 1]\n} tail"
    );

    // Mismatched document counts, gaps, leading prefix, or JSON shape fail closed as Malformed.
    assert_eq!(
        apply_compact_edits(r#"{"a":1}"#, r#"{"a":1} {"b":2}"#, r#"{"a":1}"#)
            .expect_err("count mismatch")
            .disposition,
        Disposition::Blocked(BlockReason::Malformed)
    );
    assert_eq!(
        apply_compact_edits(
            "a {\"x\":1} tail1",
            "a {\"x\":1} tail2",
            "a {\"x\":1} tail2"
        )
        .expect_err("trailing gap mismatch")
        .disposition,
        Disposition::Blocked(BlockReason::Malformed)
    );
    assert_eq!(
        apply_compact_edits("lead1 {\"x\":1}", "lead2 {\"x\":1}", "lead2 {\"x\":1}")
            .expect_err("leading gap mismatch")
            .disposition,
        Disposition::Blocked(BlockReason::Malformed)
    );
    assert_eq!(
        apply_compact_edits(r#"{"x":1}"#, r#"{"x":1}"#, r#"{"x":"1"}"#)
            .expect_err("shape mismatch")
            .disposition,
        Disposition::Blocked(BlockReason::Malformed)
    );
    assert_eq!(
        apply_compact_edits(r#"{"x":1}"#, r#"{"x":2}"#, r#"{"x":3}"#)
            .expect_err("original != compact")
            .disposition,
        Disposition::Blocked(BlockReason::Malformed)
    );
}

#[test]
fn verify_rendered_json_enforces_canonical_and_stability() {
    let pii = email_pii(PrivacyAction::Redact);
    let redactor = Redactor::new(&BTreeMap::from([("S".into(), "tok-secret".into())]));

    assert!(check_rendered_json("same", "same", Some(&pii), &redactor).is_ok());
    assert!(
        check_rendered_json(
            r#"{"msg":"user@example.test"}"#,
            r#"{"msg":"[REDACTED:EMAIL]"}"#,
            Some(&pii),
            &redactor,
        )
        .is_ok()
    );

    let non_canonical = check_rendered_json(
        r#"{"msg":"user@example.test"}"#,
        r#"{ "msg": "[REDACTED:EMAIL]" }"#,
        Some(&pii),
        &redactor,
    )
    .expect_err("non-canonical rejected");
    assert_eq!(
        non_canonical.disposition,
        Disposition::Blocked(BlockReason::Unstable)
    );
    assert!(
        verify_rendered_json(
            r#"{"msg":"user@example.test"}"#,
            r#"{ "msg": "[REDACTED:EMAIL]" }"#,
            Some(&pii),
            &redactor,
            false,
        )
        .is_ok()
    );
}

#[test]
fn verify_rendered_json_blocks_unstable_and_check_json_cap_enforces_bounds() {
    let pii = email_pii(PrivacyAction::Redact);
    let blocking = email_pii(PrivacyAction::Block);
    let redactor = Redactor::new(&BTreeMap::from([("S".into(), "tok-secret".into())]));

    assert_eq!(
        check_rendered_json(
            r#"{"msg":"a user@example.test"}"#,
            r#"{"msg":"b user@example.test"}"#,
            Some(&pii),
            &redactor,
        )
        .expect_err("unstable")
        .disposition,
        Disposition::Blocked(BlockReason::Unstable)
    );
    assert_eq!(
        check_rendered_json(
            r#"{"msg":"a"}"#,
            r#"{"msg":"user@example.test"}"#,
            Some(&blocking),
            &redactor,
        )
        .expect_err("blocked")
        .disposition,
        Disposition::Blocked(BlockReason::Rule)
    );
    assert_eq!(
        check_rendered_json(r#"{"a":1}"#, r#"{"a":1} {"b":2}"#, Some(&pii), &redactor)
            .expect_err("count mismatch")
            .disposition,
        Disposition::Blocked(BlockReason::Malformed)
    );
    assert_eq!(
        check_rendered_json("1", "2", Some(&pii), &redactor)
            .expect_err("number changed")
            .disposition,
        Disposition::Blocked(BlockReason::Malformed)
    );

    assert!(check_json_cap(r#"{"a":1} trailing"#, r#"{"a":1} tr"#).is_ok());
    assert_eq!(
        check_json_cap(r#"{"a":123456}"#, r#"{"a":12"#)
            .expect_err("truncated")
            .disposition,
        Disposition::Blocked(BlockReason::Limit)
    );
    assert_eq!(
        scan_error_decision(JsonScanError::Malformed).disposition,
        Disposition::Blocked(BlockReason::Malformed)
    );
    assert_eq!(
        scan_error_decision(JsonScanError::Limit).disposition,
        Disposition::Blocked(BlockReason::Limit)
    );
}
