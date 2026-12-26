use std::collections::BTreeMap;

use rstest::rstest;
use serde_json::{Value, json};

use super::*;
use crate::events::Redactor;
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::apply;

const EMAIL: &str = "synthetic@example.test";
const EMAIL_MARKER: &str = "[REDACTED:EMAIL]";
const FIELD_MARKER: &str = "[REDACTED:FIELD]";
const LUHN_MARKER: &str = "[REDACTED:LUHN]";
const REGEX_MARKER: &str = "[REDACTED:REGEX]";

fn policy(recognizers: Vec<Recognizer>, fields: Vec<FieldRule>) -> ResolvedMiddleware {
    ResolvedMiddleware {
        pii: Some(PiiSettings {
            fields,
            recognizers,
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    }
}

fn email(action: PrivacyAction) -> Recognizer {
    Recognizer::Email {
        id: "email".to_owned(),
        action,
    }
}

fn regex(id: &str, pattern: &str, action: PrivacyAction) -> Recognizer {
    Recognizer::Regex {
        id: id.to_owned(),
        action,
        pattern: pattern.to_owned(),
    }
}

fn field(id: &str, pointer: &str) -> FieldRule {
    FieldRule {
        id: id.to_owned(),
        pointer: pointer.to_owned(),
        action: PrivacyAction::Redact,
    }
}

fn report(id: &str, entity: EntityType, count: usize) -> RuleCount {
    RuleCount {
        rule_id: id.to_owned(),
        entity,
        count,
    }
}

fn redact_text(input: &mut String, policy: &ResolvedMiddleware) -> Decision {
    apply(Payload::Text(input), Boundary::Content, policy, None)
}

#[rstest]
#[case::email(EMAIL, EMAIL_MARKER, "email", EntityType::Email)]
#[case::luhn("4111-1111-1111-1111", LUHN_MARKER, "luhn", EntityType::Luhn)]
#[case::luhn_at_digit_cap("9111111111111111115", LUHN_MARKER, "luhn", EntityType::Luhn)]
#[case::unicode_regex("élan42", REGEX_MARKER, "fixture", EntityType::Regex)]
fn recognizers_replace_only_complete_spans(
    #[case] fixture: &str,
    #[case] marker: &str,
    #[case] rule_id: &str,
    #[case] entity: EntityType,
) {
    let policy = policy(
        vec![
            regex("fixture", r"élan[0-9]+", PrivacyAction::Redact),
            Recognizer::Luhn {
                id: "luhn".to_owned(),
                action: PrivacyAction::Redact,
            },
            email(PrivacyAction::Redact),
        ],
        vec![],
    );
    let mut text = format!("🧪 ({fixture}), ({fixture}) ✓");
    let decision = redact_text(&mut text, &policy);
    assert_eq!(decision.disposition, Disposition::Redacted);
    assert_eq!(decision.rules, vec![report(rule_id, entity, 2)]);
    let expected = format!("🧪 ({marker}), ({marker}) ✓");
    assert_eq!(text, expected);
    let second = redact_text(&mut text, &policy);
    assert_eq!(second.disposition, Disposition::Unchanged);
    assert!(second.rules.is_empty());
    assert_eq!(text, expected);
}

#[rstest]
#[case::invalid_local("double..dot@example.test")]
#[case::missing_tld("synthetic@example")]
#[case::invalid_label("synthetic@-example.test")]
#[case::underscore_domain("synthetic@example_test.invalid")]
#[case::unicode_local("ésynthetic@example.test")]
#[case::wrong_spaced_checksum("4111 1111 1111 1112")]
#[case::wrong_hyphenated_checksum("4111-1111-1111-1112")]
#[case::valid_checksum_overlength("91111111111111111114")]
#[case::overlength_with_valid_suffix("09111111111111111115")]
#[case::overlength_hyphenated("1234-4111111111111111")]
#[case::embedded_checksum("sku4111111111111111")]
#[case::regex_near_miss("élanx")]
#[case::zero_width_only("word")]
fn recognizer_near_misses_are_unchanged(#[case] fixture: &str) {
    let policy = policy(
        vec![
            regex("fixture", r"élan[0-9]+", PrivacyAction::Redact),
            regex("word_boundary", r"\b", PrivacyAction::Block),
            Recognizer::Luhn {
                id: "luhn".to_owned(),
                action: PrivacyAction::Redact,
            },
            email(PrivacyAction::Redact),
        ],
        vec![],
    );
    let mut text = fixture.to_owned();
    let decision = redact_text(&mut text, &policy);
    assert_eq!(decision.disposition, Disposition::Unchanged);
    assert!(decision.rules.is_empty());
    assert_eq!(text, fixture);
}

#[rstest]
#[case::leading_field("202406 4111111111111111", "202406 [REDACTED:LUHN]", 1)]
#[case::trailing_field("4111111111111111 202406", "[REDACTED:LUHN] 202406", 1)]
#[case::joined_checksum("00 4111111111111111", "[REDACTED:LUHN]", 1)]
#[case::delimited_fields("00, 4111111111111111", "00, [REDACTED:LUHN]", 1)]
#[case::two_tokens(
    "4111111111111111 4111111111111111",
    "[REDACTED:LUHN] [REDACTED:LUHN]",
    2
)]
#[case::grouped_and_contiguous(
    "4111 1111 1111 1111 4111111111111111",
    "[REDACTED:LUHN] [REDACTED:LUHN]",
    2
)]
fn luhn_selects_complete_matches(
    #[case] fixture: &str,
    #[case] expected: &str,
    #[case] count: usize,
) {
    let policy = policy(
        vec![Recognizer::Luhn {
            id: "luhn".to_owned(),
            action: PrivacyAction::Redact,
        }],
        vec![],
    );
    let mut text = fixture.to_owned();
    let decision = redact_text(&mut text, &policy);
    assert_eq!(decision.disposition, Disposition::Redacted);
    assert_eq!(
        decision.rules,
        vec![report("luhn", EntityType::Luhn, count)]
    );
    assert_eq!(text, expected);
    let repeat = redact_text(&mut text, &policy);
    assert_eq!(repeat.disposition, Disposition::Unchanged);
    assert!(repeat.rules.is_empty());
    assert_eq!(text, expected);
}

#[test]
fn structured_rules_use_rfc6901_and_count_original_overlaps() {
    let policy = policy(
        vec![email(PrivacyAction::Redact)],
        vec![
            field("leaf", "/a~1b/~0x/1"),
            field("missing", "/a~1b/~0x/01"),
        ],
    );
    let mut value = json!({"a/b": {"~x": ["control", EMAIL]}, "": "empty key"});
    let decision = apply(Payload::Json(&mut value), Boundary::Content, &policy, None);
    assert_eq!(decision.disposition, Disposition::Redacted);
    assert_eq!(
        decision.rules,
        vec![
            report("email", EntityType::Email, 1),
            report("leaf", EntityType::Field, 1)
        ]
    );
    let expected = json!({"a/b": {"~x": ["control", FIELD_MARKER]}, "": "empty key"});
    assert_eq!(value, expected);
    let second = apply(Payload::Json(&mut value), Boundary::Content, &policy, None);
    assert_eq!(second.disposition, Disposition::Unchanged);
    assert!(second.rules.is_empty());
    assert_eq!(value, expected);
}

#[test]
fn empty_pointer_targets_the_root_and_preserves_required_types() {
    let policy = policy(vec![], vec![field("root", "")]);
    let mut value = json!("root fixture");
    let decision = apply(Payload::Json(&mut value), Boundary::Content, &policy, None);
    assert_eq!(decision.disposition, Disposition::Redacted);
    assert_eq!(value, json!(FIELD_MARKER));

    for mut value in [json!(4), json!({"message": "fixture"}), json!(null)] {
        let original = value.clone();
        let decision = apply(Payload::Json(&mut value), Boundary::Content, &policy, None);
        assert_eq!(
            decision.disposition,
            Disposition::Blocked(BlockReason::RequiredType)
        );
        assert_eq!(decision.rules, vec![report("root", EntityType::Field, 1)]);
        assert_eq!(value, original);
    }
}

#[test]
fn overlapping_matches_remove_the_union_and_block_takes_precedence() {
    let a = regex("a", "éabc", PrivacyAction::Redact);
    let b = regex("b", "bc雪", PrivacyAction::Redact);
    let blocker = regex("z", "abc", PrivacyAction::Block);
    let original = "🧪 éabc雪 ✓";
    for order in [vec![a.clone(), b.clone()], vec![b.clone(), a.clone()]] {
        let mut text = original.to_owned();
        let decision = redact_text(&mut text, &policy(order, vec![]));
        assert_eq!(decision.disposition, Disposition::Redacted);
        assert_eq!(
            decision.rules,
            vec![
                report("a", EntityType::Regex, 1),
                report("b", EntityType::Regex, 1)
            ]
        );
        assert_eq!(text, format!("🧪 {REGEX_MARKER} ✓"));
    }
    for order in [
        vec![a.clone(), blocker.clone(), b.clone()],
        vec![blocker, b, a],
    ] {
        let mut text = original.to_owned();
        let decision = redact_text(&mut text, &policy(order, vec![]));
        assert_eq!(
            decision.disposition,
            Disposition::Blocked(BlockReason::Rule)
        );
        assert_eq!(
            decision.rules,
            vec![
                report("a", EntityType::Regex, 1),
                report("b", EntityType::Regex, 1),
                report("z", EntityType::Regex, 1)
            ]
        );
        assert_eq!(text, original);
    }
}

#[rstest]
#[case::configured_block(json!("protected value"), PrivacyAction::Block, BlockReason::Rule, "rule")]
#[case::required_type(json!(42), PrivacyAction::Redact, BlockReason::RequiredType, "required_type")]
fn blocked_json_leaves_independent_edits_unapplied(
    #[case] protected: Value,
    #[case] action: PrivacyAction,
    #[case] reason: BlockReason,
    #[case] wire_reason: &str,
) {
    const SECRET: &str = "fixture-secret-token";
    let policy = policy(
        vec![email(PrivacyAction::Redact)],
        vec![FieldRule {
            action,
            ..field("protected", "/protected")
        }],
    );
    let redactor = Redactor::new(&BTreeMap::from([("fixture".to_owned(), SECRET.to_owned())]));
    let original = json!({"a_contact": EMAIL, "b_secret": SECRET, "protected": protected});
    let mut value = original.clone();
    let decision = apply(
        Payload::Json(&mut value),
        Boundary::Content,
        &policy,
        Some(&redactor),
    );
    assert_eq!(value, original);
    assert_eq!(decision.disposition, Disposition::Blocked(reason));
    assert_eq!(
        serde_json::to_value(&decision).unwrap(),
        json!({
            "disposition": {"blocked": wire_reason},
            "rules": [
                {"rule_id": "email", "entity": "email", "count": 1},
                {"rule_id": "protected", "entity": "field", "count": 1},
            ]
        })
    );
    let debug = format!("{decision:?}");
    assert!(!debug.contains(EMAIL));
    assert!(!debug.contains(SECRET));
}

#[test]
fn protected_targets_and_invalid_schema_changes_are_blocked() {
    let policy = policy(vec![email(PrivacyAction::Redact)], vec![]);
    let mut target = format!("https://example.test/request?email={EMAIL}");
    let original = target.clone();
    let decision = apply(
        Payload::Text(&mut target),
        Boundary::Identity,
        &policy,
        None,
    );
    assert_eq!(
        decision.disposition,
        Disposition::Blocked(BlockReason::Identity)
    );
    assert_eq!(decision.rules, vec![report("email", EntityType::Email, 1)]);
    assert_eq!(target, original);

    let mut args = json!({"tool": {"id": EMAIL}, "body": EMAIL, "control": "safe"});
    let original = args.clone();
    let schema =
        jsonschema::validator_for(&json!({"properties": {"body": {"const": EMAIL}}})).unwrap();
    let accepts = |_: &Value| true;
    let validates = |value: &Value| schema.is_valid(value);
    let boundaries = [
        (
            Boundary::Structured {
                protected: &["/tool"],
                is_valid: &accepts,
            },
            BlockReason::Identity,
        ),
        (
            Boundary::Structured {
                protected: &[],
                is_valid: &validates,
            },
            BlockReason::Schema,
        ),
    ];
    for (boundary, expected) in boundaries {
        let decision = apply(Payload::Json(&mut args), boundary, &policy, None);
        assert_eq!(decision.disposition, Disposition::Blocked(expected));
        assert_eq!(decision.rules, vec![report("email", EntityType::Email, 2)]);
        assert_eq!(args, original);
    }
    let decision = apply(
        Payload::Json(&mut args),
        Boundary::Structured {
            protected: &["/control"],
            is_valid: &|_: &Value| true,
        },
        &policy,
        None,
    );
    assert_eq!(decision.disposition, Disposition::Redacted);
    assert_eq!(
        args,
        json!({"tool": {"id": EMAIL_MARKER}, "body": EMAIL_MARKER, "control": "safe"})
    );
}

#[test]
fn object_keys_cannot_be_rewritten() {
    let policy = policy(vec![email(PrivacyAction::Redact)], vec![]);
    let mut keyed = json!({(EMAIL): "control"});
    let original = keyed.clone();
    let decision = apply(Payload::Json(&mut keyed), Boundary::Content, &policy, None);
    assert_eq!(
        decision.disposition,
        Disposition::Blocked(BlockReason::Identity)
    );
    assert_eq!(keyed, original);
}

#[test]
fn explicit_blocks_include_literal_marker_labels() {
    let policy = policy(
        vec![
            regex("label", "EMAIL", PrivacyAction::Block),
            email(PrivacyAction::Redact),
        ],
        vec![],
    );
    let mut text = EMAIL_MARKER.to_owned();
    let decision = apply(Payload::Text(&mut text), Boundary::Identity, &policy, None);
    assert_eq!(
        decision.disposition,
        Disposition::Blocked(BlockReason::Rule)
    );
    assert_eq!(decision.rules, vec![report("label", EntityType::Regex, 1)]);
    assert_eq!(text, EMAIL_MARKER);

    let original = json!({(EMAIL_MARKER): [EMAIL_MARKER, EMAIL]});
    let mut value = original.clone();
    let decision = apply(Payload::Json(&mut value), Boundary::Content, &policy, None);
    assert_eq!(
        decision.disposition,
        Disposition::Blocked(BlockReason::Rule)
    );
    assert_eq!(
        decision.rules,
        vec![
            report("email", EntityType::Email, 1),
            report("label", EntityType::Regex, 2),
        ]
    );
    assert_eq!(value, original);
}

#[test]
fn candidate_marker_labels_must_pass_block_rules() {
    let policy = policy(
        vec![
            regex("label", "EMAIL", PrivacyAction::Block),
            email(PrivacyAction::Redact),
        ],
        vec![],
    );
    let mut text = EMAIL.to_owned();
    let decision = redact_text(&mut text, &policy);
    assert_eq!(
        decision.disposition,
        Disposition::Blocked(BlockReason::Unstable)
    );
    assert_eq!(decision.rules, vec![report("email", EntityType::Email, 1)]);
    assert_eq!(text, EMAIL);

    let original = json!({"contact": EMAIL});
    let mut value = original.clone();
    let decision = apply(Payload::Json(&mut value), Boundary::Content, &policy, None);
    assert_eq!(
        decision.disposition,
        Disposition::Blocked(BlockReason::Unstable)
    );
    assert_eq!(decision.rules, vec![report("email", EntityType::Email, 1)]);
    assert_eq!(value, original);
}

#[test]
fn compatible_redact_rules_leave_generated_markers_stable() {
    let policy = policy(
        vec![regex("label", "fixture|REGEX", PrivacyAction::Redact)],
        vec![],
    );
    let mut text = "fixture".to_owned();
    let first = redact_text(&mut text, &policy);
    assert_eq!(first.disposition, Disposition::Redacted);
    assert_eq!(first.rules, vec![report("label", EntityType::Regex, 1)]);
    assert_eq!(text, REGEX_MARKER);
    let repeat = redact_text(&mut text, &policy);
    assert_eq!(repeat.disposition, Disposition::Unchanged);
    assert!(repeat.rules.is_empty());
    assert_eq!(text, REGEX_MARKER);
}

#[test]
fn malformed_sources_are_refused_under_active_policy() {
    let active = policy(vec![email(PrivacyAction::Redact)], vec![]);
    let disabled = ResolvedMiddleware::default();
    for fragment in ["synthetic@exam", "ple.test"] {
        let mut text = fragment.to_owned();
        assert_eq!(
            redact_text(&mut text, &active).disposition,
            Disposition::Unchanged
        );
    }
    let decision = apply(Payload::Malformed, Boundary::Content, &active, None);
    assert_eq!(
        decision.disposition,
        Disposition::Blocked(BlockReason::Malformed)
    );
    assert!(decision.rules.is_empty());
    let mut text = EMAIL.to_owned();
    assert_eq!(
        redact_text(&mut text, &disabled).disposition,
        Disposition::Unchanged
    );
    assert_eq!(text, EMAIL);
}

#[test]
fn secret_composition_checks_the_original_before_mutating_either_match() {
    let active = policy(vec![email(PrivacyAction::Redact)], vec![]);
    let secrets = Redactor::new(&BTreeMap::from([(
        "secret".to_owned(),
        "example.test extra".to_owned(),
    )]));
    let mut value = json!({"note": format!("before {EMAIL} extra after"), "safe": "control"});
    let decision = apply(
        Payload::Json(&mut value),
        Boundary::Content,
        &active,
        Some(&secrets),
    );
    assert_eq!(decision.disposition, Disposition::Redacted);
    assert_eq!(decision.rules, vec![report("email", EntityType::Email, 1)]);
    let expected = json!({"note": EMAIL_MARKER, "safe": "control"});
    assert_eq!(value, expected);
    let second = apply(
        Payload::Json(&mut value),
        Boundary::Content,
        &active,
        Some(&secrets),
    );
    assert_eq!(second.disposition, Disposition::Unchanged);
    assert!(second.rules.is_empty());
    assert_eq!(value, expected);

    let secrets = Redactor::new(&BTreeMap::from([(
        "secret".to_owned(),
        "fixture-secret-token".to_owned(),
    )]));
    let mut value = json!([EMAIL, "before fixture-secret-token after"]);
    assert_eq!(
        apply(
            Payload::Json(&mut value),
            Boundary::Content,
            &active,
            Some(&secrets)
        )
        .disposition,
        Disposition::Redacted
    );
    assert_eq!(value, json!([EMAIL_MARKER, "before *** after"]));
    assert_eq!(
        serde_json::to_value(&decision).unwrap(),
        json!({
            "disposition": "redacted",
            "rules": [{"rule_id": "email", "entity": "email", "count": 1}]
        })
    );
    let formatted = format!("{decision:?}");
    assert!(!formatted.contains(EMAIL));
    assert!(!formatted.contains("example.test extra"));
}

#[test]
fn unsafe_rescan_and_evaluation_limits_block_without_mutation() {
    let unstable = policy(
        vec![regex(
            "token",
            r"^token|\[REDACTED:REGEX\]token",
            PrivacyAction::Redact,
        )],
        vec![],
    );
    let mut text = "tokentoken".to_owned();
    assert_eq!(
        redact_text(&mut text, &unstable).disposition,
        Disposition::Blocked(BlockReason::Unstable)
    );
    assert_eq!(text, "tokentoken");

    let broad = policy(vec![regex("many", "x", PrivacyAction::Redact)], vec![]);
    let mut at_limit = "x".repeat(MAX_MATCHES);
    let decision = redact_text(&mut at_limit, &broad);
    assert_eq!(decision.disposition, Disposition::Redacted);
    assert_eq!(
        decision.rules,
        vec![report("many", EntityType::Regex, MAX_MATCHES)]
    );
    assert_eq!(at_limit, REGEX_MARKER.repeat(MAX_MATCHES));

    let original = "x".repeat(MAX_MATCHES + 1);
    let mut text = original.clone();
    let decision = redact_text(&mut text, &broad);
    assert_eq!(
        decision.disposition,
        Disposition::Blocked(BlockReason::Limit)
    );
    assert!(decision.rules.is_empty());
    assert_eq!(text, original);

    let invalid = policy(vec![regex("fixture", "[", PrivacyAction::Redact)], vec![]);
    let mut text = EMAIL.to_owned();
    assert_eq!(
        redact_text(&mut text, &invalid).disposition,
        Disposition::Blocked(BlockReason::InvalidPolicy)
    );
    assert_eq!(text, EMAIL);
}

#[rstest]
#[case::no_policy_no_secret("none", "none", "clean", None)]
#[case::no_policy_no_secret_email("none", "none", EMAIL, None)]
#[case::no_policy_noop_secret("none", "noop", "fixture-secret-token", None)]
#[case::no_policy_active_clean("none", "active", "clean", None)]
#[case::no_policy_active_email("none", "active", EMAIL, None)]
#[case::no_policy_active_secret(
    "none",
    "active",
    "fixture-secret-token",
    Some(BlockReason::Identity)
)]
#[case::redact_no_secret_clean("redact", "none", "clean", None)]
#[case::redact_no_secret_email("redact", "none", EMAIL, Some(BlockReason::Identity))]
#[case::redact_active_secret(
    "redact",
    "active",
    "fixture-secret-token",
    Some(BlockReason::Identity)
)]
#[case::redact_active_both(
    "redact",
    "active",
    "synthetic@example.test fixture-secret-token",
    Some(BlockReason::Identity)
)]
#[case::block_no_secret_email("block", "none", EMAIL, Some(BlockReason::Rule))]
#[case::block_active_both(
    "block",
    "active",
    "synthetic@example.test fixture-secret-token",
    Some(BlockReason::Rule)
)]
#[case::invalid_no_secret_clean("invalid", "none", "clean", Some(BlockReason::InvalidPolicy))]
#[case::invalid_active_secret(
    "invalid",
    "active",
    "fixture-secret-token",
    Some(BlockReason::InvalidPolicy)
)]
fn check_identity_covers_policy_and_secret_matrix(
    #[case] pii_mode: &str,
    #[case] secret_mode: &str,
    #[case] input: &str,
    #[case] expected_block: Option<BlockReason>,
) {
    let middleware = match pii_mode {
        "none" => None,
        "redact" => Some(policy(vec![email(PrivacyAction::Redact)], vec![])),
        "block" => Some(policy(vec![email(PrivacyAction::Block)], vec![])),
        "invalid" => Some(policy(
            vec![regex("fixture", "[", PrivacyAction::Redact)],
            vec![],
        )),
        other => panic!("unexpected pii mode: {other}"),
    };
    let noop = Redactor::default();
    let active = Redactor::new(&BTreeMap::from([(
        "fixture".to_owned(),
        "fixture-secret-token".to_owned(),
    )]));
    let secrets = match secret_mode {
        "none" => None,
        "noop" => Some(&noop),
        "active" => Some(&active),
        other => panic!("unexpected secret mode: {other}"),
    };

    let got = crate::middleware::privacy::check_identity(input, middleware.as_ref(), secrets);
    match expected_block {
        None => assert_eq!(got, Ok(())),
        Some(reason) => {
            let decision = got.expect_err("identity check must block");
            assert_eq!(decision.disposition, Disposition::Blocked(reason));
            if pii_mode == "redact" && input.contains(EMAIL)
                || pii_mode == "block" && input.contains(EMAIL)
            {
                assert_eq!(decision.rules, vec![report("email", EntityType::Email, 1)]);
            } else {
                assert!(decision.rules.is_empty());
            }
        },
    }
}
