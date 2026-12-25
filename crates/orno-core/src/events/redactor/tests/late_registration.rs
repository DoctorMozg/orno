//! Secrets registered while streamed text is held back.

use super::*;

#[test]
fn unused_patterns_do_not_change_a_safe_marker() {
    let input = "before placeholder after";
    for unused in ["other", "unused*value", "unused*█value"] {
        let redactor = Arc::new(redactor_with(&[("raw", "placeholder"), ("unused", unused)]));
        assert_delta_redaction(&redactor, &[input], "before *** after");
    }
    let redactor = Arc::new(redactor_with(&[("raw", "placeholder")]));
    redactor.register("unused*value");
    assert_delta_redaction(&redactor, &[input], "before *** after");
}

#[rstest]
#[case::next_push(true)]
#[case::direct_finish(false)]
fn registration_cannot_complete_a_secret_from_an_emitted_marker(#[case] push: bool) {
    let redactor = Arc::new(redactor_with(&[("raw", "placeholder")]));
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    let input = "placeholderfake-token-suffix";
    let before = stream.push(input);
    assert_eq!(before, "***");
    let late = "***fake-token-suffix";
    redactor.register(late);
    if push {
        assert!(stream.push(&"z".repeat(80)).is_empty());
        assert!(stream.push(&"w".repeat(80)).is_empty());
    }
    assert!(stream.finish().is_empty());
    assert_eq!(before, "***");
    assert!(!redactor.redact(input).contains(late));

    let fresh = "a fresh turn ".repeat(12);
    assert_eq!(stream.push(&fresh) + &stream.finish(), fresh);
}

#[test]
fn registration_checks_an_ordinary_emitted_suffix() {
    let redactor = Arc::new(redactor_with(&[("raw", "aa")]));
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    assert_eq!(stream.push("safe tailXYZ"), "safe tail");
    redactor.register("tailXYZ");
    assert!(stream.finish().is_empty());
}

#[test]
fn registration_after_the_no_secret_fast_path_checks_the_live_boundary() {
    let redactor = Arc::new(Redactor::default());
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    assert_eq!(stream.push("safe prefix "), "safe prefix ");
    redactor.register("prefix suffix");
    assert!(stream.push("suf").is_empty());
    assert!(stream.push("fix").is_empty());
    assert!(stream.finish().is_empty());
}

#[test]
fn registration_redacts_a_new_match_wholly_in_the_held_text() {
    let redactor = Arc::new(redactor_with(&[("raw", "placeholder")]));
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    assert_eq!(stream.push("here is a long prefix and NEW"), "here is ");
    redactor.register("NEW");
    assert_eq!(stream.finish(), "a long prefix and ***");
}

#[test]
fn registration_checks_original_bytes_before_an_open_span() {
    let redactor = Arc::new(redactor_with(&[("raw", "aa")]));
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    assert_eq!(stream.push("aaaaaaaa"), "***");
    redactor.register("aaaaaNEW");
    assert!(stream.push("NEW tail").is_empty());
    assert!(stream.finish().is_empty());
    assert_eq!(redactor.redact("aaaaaaaaNEW tail"), "*** tail");
}

#[test]
fn unrelated_registration_keeps_a_preexisting_boundary_repair() {
    let redactor = Arc::new(redactor_with(&[("raw", "ab"), ("edge", "***xy")]));
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    let input = "abxyXXXXXXXX";
    assert!(stream.push(input).is_empty());
    redactor.register("UNUSED");
    let tail = stream.finish();
    assert_eq!(tail, "xyXXXXXXXX");
    assert_eq!(redactor.redact(input), tail);
}

#[test]
fn registration_with_an_unverifiable_emitted_boundary_suppresses_the_stream() {
    let redactor = Arc::new(Redactor::default());
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    let key_head: String = (0x4e00..0x5400).filter_map(char::from_u32).collect();
    let prefix = "x".repeat(128 * 1024) + &key_head;
    assert_eq!(stream.push(&prefix), prefix);
    redactor.register(&(key_head + "tail"));
    assert!(stream.push("tail").is_empty());
    assert!(stream.finish().is_empty());
}

#[test]
fn registration_can_rule_out_a_match_in_a_short_gap_in_emitted_history() {
    let redactor = Arc::new(Redactor::default());
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    let prefix = "~".repeat(MIN_STREAM_HISTORY_BYTES + 1);
    assert_eq!(stream.push(&prefix), prefix);

    redactor.register(&format!("{}ZZ", "!".repeat(1365)));
    assert_eq!(redactor.max_secret_len(), MIN_STREAM_HISTORY_BYTES + 1);
    let mut tail = stream.push("clean tail");
    tail.push_str(&stream.finish());
    assert_eq!(tail, "clean tail");
}

#[test]
fn registration_blocks_when_a_pattern_matches_across_the_escaped_history_gap() {
    let redactor = Arc::new(Redactor::default());
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    let prefix = format!("$\n{}", "~".repeat(MIN_STREAM_HISTORY_BYTES - 1));
    assert_eq!(stream.push(&prefix), prefix);

    redactor.register(&format!("{}ZZ", "!".repeat(1365)));
    redactor.register(&format!(r"$\n{}", "~".repeat(32)));
    assert_eq!(redactor.max_secret_len(), MIN_STREAM_HISTORY_BYTES + 1);
    assert_ne!(redactor.redact(&prefix), prefix);
    assert!(stream.push("clean tail").is_empty());
    assert!(stream.finish().is_empty());
}

#[test]
fn registration_needs_only_crossing_overlap_from_original_history() {
    let redactor = Arc::new(Redactor::from_values(vec!["aa".into(), "bbb".into()]));
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    let prefix = "x".repeat(MIN_STREAM_HISTORY_BYTES + 1);
    assert_eq!(stream.push(&format!("{prefix}aa")), prefix);
    assert_eq!(stream.push("x"), "***");

    redactor.register(&format!("{}ZZ", "!".repeat(1365)));
    assert_eq!(redactor.max_secret_len(), MIN_STREAM_HISTORY_BYTES + 1);
    assert_eq!(stream.finish(), "x");
}

#[rstest]
#[case::regular_delta(false)]
#[case::final_flush(true)]
fn registration_waits_until_admission_completes(#[case] finish: bool) {
    let redactor = Arc::new(Redactor::from_values(vec!["tok".into()]));
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    std::thread::scope(|scope| {
        let (admitting, begin) = std::sync::mpsc::sync_channel(0);
        let (observed, contention) = std::sync::mpsc::sync_channel(0);
        let redactor = &redactor;
        scope.spawn(move || {
            begin.recv().unwrap();
            let blocked = matches!(
                redactor.patterns.try_write(),
                Err(std::sync::TryLockError::WouldBlock)
            );
            if !blocked {
                redactor.register("later");
            }
            observed.send(blocked).unwrap();
            if blocked {
                redactor.register("later");
            }
        });
        let admit = move |text: String| {
            admitting.send(()).unwrap();
            (text, contention.recv().unwrap())
        };
        let (text, blocked) = if finish {
            assert!(stream.push("ok").is_empty());
            stream.finish_with(admit)
        } else {
            stream.push_with("ok!!", admit)
        };
        assert_eq!(text, "ok");
        assert!(blocked, "registration published before admission");
    });
    assert_eq!(redactor.redact("later"), "***");
}

#[test]
fn late_registration_checks_json_escaping_across_an_emitted_marker() {
    let redactor = Arc::new(redactor_with(&[("raw", "placeholder")]));
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    assert_eq!(stream.push(r#"placeholder"suffix1234567890"#), "***");
    redactor.register(r#"***\"suffix"#);
    assert!(stream.finish().is_empty());
}

#[test]
fn registration_can_omit_an_unsafe_pending_marker_and_keep_the_tail() {
    let redactor = Arc::new(Redactor::from_values(vec!["tok".into(), "long".into()]));
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    assert_eq!(stream.push("lefttok"), "left");
    redactor.register("left***");
    assert!(stream.push(" safe tail").is_empty());
    assert_eq!(stream.finish(), " safe tail");
}

#[test]
fn pending_marker_can_be_omitted_at_the_right_edge_after_registration() {
    let redactor = Arc::new(Redactor::from_values(vec!["tok".into(), "long".into()]));
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    assert_eq!(stream.push("lefttok"), "left");
    redactor.register("left***tail");
    assert!(stream.push("tail").is_empty());
    assert_eq!(stream.finish(), "tail");
    assert_eq!(redactor.redact("lefttoktail"), "lefttail");
}

#[test]
fn fixed_patterns_keep_clean_text_at_the_right_edge_of_a_marker() {
    let redactor = Arc::new(Redactor::from_values(vec!["tok".into(), "***tail".into()]));
    let input = "lefttoktail";
    for cut in 0..=input.len() {
        assert_delta_redaction(&redactor, &[&input[..cut], &input[cut..]], "lefttail");
    }
}

#[test]
fn pending_marker_omission_rechecks_the_next_join_at_every_split() {
    let redactor = Arc::new(Redactor::from_values(vec![
        "tok".into(),
        "***x".into(),
        "leftxy".into(),
    ]));
    let input = "lefttokxy";
    for cut in 0..=input.len() {
        assert_delta_redaction(&redactor, &[&input[..cut], &input[cut..]], "leftx");
    }
}

#[rstest]
#[case::across_pending_and_held(&["tok", "***ZZZZ"], "abcdefg", "abcd", "", "******efg")]
#[case::across_pending_and_next_push(&["tok", "***ZZZZ"], "abcdefg", "abcd", " safe text", "******efg safe text")]
#[case::inside_pending_original(&["tok", "key", "******", "***ZZZZZZZ"], "keyXabcdefghij", "keyXa", "", "***bcdefghij")]
fn registration_rechecks_the_original_source_of_pending_output(
    #[case] patterns: &[&str],
    #[case] tail: &str,
    #[case] secret: &str,
    #[case] next: &str,
    #[case] expected: &str,
) {
    let redactor = Arc::new(Redactor::from_values(
        patterns.iter().map(|pattern| (*pattern).into()).collect(),
    ));
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    let input = format!("lefttok{tail}");
    assert_eq!(stream.push(&input), "left");
    redactor.register(secret);
    let prefix = if next.is_empty() {
        String::new()
    } else {
        stream.push(next)
    };
    assert_eq!(prefix + &stream.finish(), expected);
    assert_eq!(redactor.redact(&(input + next)), format!("left{expected}"));
}

#[rstest]
#[case::known_suffix_rules_out_a_crossing("old-ABC", 3, "xXYZtail", "tail")]
#[case::crossing_may_start_in_missing_history("old-ABC", 3, "xABCtail", "")]
#[case::crossing_in_the_escaped_projection("old-\n", 1, r"x\ntail", "")]
fn registration_checks_retained_original_bytes_before_withholding_a_tail(
    #[case] original: &str,
    #[case] retained_bytes: usize,
    #[case] secret: &str,
    #[case] expected: &str,
) {
    let redactor = Arc::new(Redactor::from_values(vec!["*".into()]));
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    // Model a previously omitted span with a small history cap to keep the fixture cheap.
    stream.stream.original.record(original, retained_bytes, 0);
    assert!(stream.stream.original.truncated);
    stream.stream.held = "tail".into();
    redactor.register(secret);
    assert_eq!(stream.finish(), expected);
}
