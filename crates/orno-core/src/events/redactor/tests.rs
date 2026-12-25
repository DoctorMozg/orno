use super::*;
use rstest::rstest;
use serde_json::json;

// OAuth registration regression tests begin.
#[cfg(feature = "mcp-auth")]
#[test]
fn oauth_capacity_preserves_live_tokens_static_patterns_and_open_delta() {
    let static_token = "fixture-static-credential";
    let redactor = Arc::new(redactor_with(&[("static", static_token)]));
    let static_lease = redactor
        .register_oauth(static_token)
        .expect("an OAuth credential can overlap a static value");
    drop(static_lease);
    let mut live = Vec::new();
    let rejected = (0..256).find_map(|index| {
        let token = format!("test-credential-{index:06}-oauth");
        if let Some(lease) = redactor.register_oauth(&token) {
            live.push((token, lease));
            None
        } else {
            Some(token)
        }
    });
    let rejected = rejected.expect("a finite set of live registrations fills the redactor");
    assert_eq!(
        redactor.redact(&rejected),
        rejected,
        "a refused token is not registered"
    );
    assert!(!live.is_empty(), "there is room for live OAuth credentials");
    for (token, _) in &live {
        assert_eq!(redactor.redact(token), "***");
    }

    let (old, released) = live.pop().expect("a live OAuth registration");
    let (prefix, suffix) = old.split_at(old.len() / 2);
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    let mut output = stream.push(&format!("before {prefix}"));
    drop(released);
    let rotation = redactor.register_oauth(&rejected);
    output.push_str(&stream.push(&format!("{suffix} after")));
    output.push_str(&stream.finish());
    assert_eq!(output, "before *** after");
    drop(stream);
    drop(rotation);

    for index in 0..256 {
        let token = format!("rotated-credential-{index:06}-oauth");
        let lease = redactor
            .register_oauth(&token)
            .expect("retired slots can be reused");
        assert_eq!(redactor.redact(&token), "***");
        drop(lease);
    }
    for (token, _) in &live {
        assert_eq!(redactor.redact(token), "***");
    }
    assert_eq!(redactor.redact(static_token), "***");
}

#[cfg(feature = "mcp-auth")]
#[test]
fn oauth_reuses_live_and_retired_bearers_at_capacity() {
    let permanent = "permanent-bearer-fixture";
    let redactor = redactor_with(&[("static", permanent)]);
    let bearer = "shared-bearer-fixture";
    let original = redactor.register_oauth(bearer).expect("first lease");
    let _other_leases: Vec<_> = (1..MAX_OAUTH_REGISTRATIONS)
        .map(|index| {
            redactor
                .register_oauth(&format!("different-bearer-{index:06}"))
                .expect("distinct bearer fits")
        })
        .collect();
    let _history = redactor.protect_oauth_history();

    let shared = redactor.register_oauth(bearer).expect("reuse live slot");
    assert!(Arc::ptr_eq(&original, &shared));
    drop((original, shared));
    let _reissued = redactor.register_oauth(bearer).expect("reuse retired slot");
    let _static = redactor.register_oauth(permanent).expect("no slot needed");
    assert_eq!(
        redactor
            .oauth_matcher()
            .snapshot()
            .redact_read_output(permanent),
        "***"
    );
    assert!(redactor.register_oauth("extra-bearer-fixture").is_none());
}

#[cfg(feature = "mcp-auth")]
#[test]
fn oauth_registration_updates_the_generation_seen_by_an_open_delta() {
    let redactor = Arc::new(Redactor::default());
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    let old = redactor
        .register_oauth("fixture-old-token")
        .expect("old token registered");
    let mut output = stream.push("before fixture-old-");
    drop(old);
    let _new = redactor
        .register_oauth("fixture-new-token")
        .expect("new token registered");
    output.push_str(&stream.push("token and fixture-new-token after"));
    output.push_str(&stream.finish());
    assert_eq!(output, "before *** and *** after");
}
// OAuth registration regression tests end.

fn redactor_with(secrets: &[(&str, &str)]) -> Redactor {
    let map: BTreeMap<String, String> = secrets
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
    Redactor::new(&map)
}

fn assert_delta_redaction(redactor: &Arc<Redactor>, chunks: &[&str], expected: &str) {
    let mut stream = DeltaRedactor::new(Arc::clone(redactor));
    let mut joined = String::new();
    for chunk in chunks {
        joined.push_str(&stream.push(chunk));
        assert!(
            expected.starts_with(&joined),
            "unexpected prefix {joined:?}"
        );
    }
    joined.push_str(&stream.finish());
    assert_eq!(joined, expected);
    assert_eq!(joined, redactor.redact(&chunks.concat()));
    assert!(stream.finish().is_empty());
}

#[rstest]
#[case("sk-SECRET-1234", "before sk-SECRET-1234 after", "before *** after")]
#[case("secret", "before c2VjcmV0 after", "before *** after")]
#[case("secret", "🍎 é secret 東京", "🍎 é *** 東京")]
fn delta_redaction_matches_whole_text_at_every_boundary(
    #[case] secret: &str,
    #[case] input: &str,
    #[case] expected: &str,
) {
    let redactor = Arc::new(redactor_with(&[("key", secret)]));
    for cut in (0..=input.len()).filter(|&cut| input.is_char_boundary(cut)) {
        let (left, right) = input.split_at(cut);
        assert_delta_redaction(&redactor, &[left, right], expected);
    }
}

#[test]
fn delta_redaction_across_one_to_three_byte_chunks() {
    let secret = "sk-SECRET-1234";
    let redactor = Arc::new(redactor_with(&[("key", secret)]));
    for width in 1..=3 {
        let chunks: Vec<_> = b"before sk-SECRET-1234 after"
            .chunks(width)
            .map(|bytes| std::str::from_utf8(bytes).unwrap())
            .collect();
        assert_delta_redaction(&redactor, &chunks, "before *** after");
    }
}

#[test]
fn delta_redaction_merges_overlaps_at_every_pair_of_cuts() {
    let redactor = Arc::new(redactor_with(&[("a", "abc"), ("b", "cde")]));
    assert_delta_redaction(&redactor, &["abc", "de"], "***");
    let input = "xxabcdeyy";
    for first in 0..=input.len() {
        for second in first..=input.len() {
            assert_delta_redaction(
                &redactor,
                &[&input[..first], &input[first..second], &input[second..]],
                "xx***yy",
            );
        }
    }
}

#[test]
fn delta_redaction_without_secrets_releases_each_chunk() {
    let mut stream = DeltaRedactor::new(Arc::new(Redactor::default()));
    for chunk in ["one", "", "é two"] {
        assert_eq!(stream.push(chunk), chunk);
    }
    assert!(stream.finish().is_empty());
}

#[test]
fn delta_redaction_keeps_long_overlap_chains_bounded() {
    let redactor = Arc::new(redactor_with(&[("key", "aa")]));
    let bound = 2 * redactor.max_secret_len() + 3;
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    let mut joined = String::new();
    let input = "a".repeat(1024 * 1024);
    for chunk in input.as_bytes().chunks(3) {
        joined.push_str(&stream.push(std::str::from_utf8(chunk).unwrap()));
        assert!("***".starts_with(&joined));
        assert!(stream.held_len() <= bound);
    }
    joined.push_str(&stream.finish());
    assert_eq!(joined, "***");
    assert_eq!(joined, redactor.redact(&input));
}

#[test]
fn delta_redaction_keeps_adjacent_matches_separate() {
    let redactor = Arc::new(redactor_with(&[("a", "aa"), ("b", "xyz")]));
    assert_delta_redaction(&redactor, &["aaaa", "aa", "xy", "z tail"], "****** tail");
}

#[test]
fn delta_redaction_uses_secrets_registered_between_pushes() {
    let redactor = Arc::new(redactor_with(&[("key", "aa")]));
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    let before = stream.push("hello world ");
    assert_eq!(before, "hello wor");
    redactor.register("brand-new-secret");
    let after = stream.push("brand-new-") + &stream.push("secret tail") + &stream.finish();
    assert_eq!(after, "ld *** tail");
}

#[test]
fn delta_redaction_keeps_an_open_span_across_registration() {
    let redactor = Arc::new(redactor_with(&[("key", "aa")]));
    let mut stream = DeltaRedactor::new(Arc::clone(&redactor));
    assert_eq!(stream.push("aaaaaaaa"), "***");
    redactor.register("abc-longer-secret");
    assert!(stream.push("bc-longer-").is_empty());
    let rest = stream.push("secret tail") + &stream.finish();
    assert_eq!(rest, " tail");
    assert_eq!(redactor.redact("aaaaaaaabc-longer-secret tail"), "*** tail");
}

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
fn redactor_literal_still_redacted() {
    // Sanity: registering encoding-aware patterns must not regress the
    // literal-secret path. `"hunter2"` itself has to stay matchable
    // alongside its base64/hex forms.
    let r = redactor_with(&[("k", "hunter2")]);
    let out = r.redact("password=hunter2 done").into_owned();
    assert_eq!(out, "password=*** done");
}

#[test]
fn redactor_redacts_base64_standard_encoded_secret() {
    // Standard base64 (`+` / `/` alphabet, `=` padding) is the form
    // most LLMs reach for when asked to encode a string. `"hunter2"`
    // encodes to `aHVudGVyMg==` and must collapse to the marker.
    let r = redactor_with(&[("k", "hunter2")]);
    let out = r.redact("leak: aHVudGVyMg== here").into_owned();
    assert_eq!(out, "leak: *** here");
}

#[test]
fn redactor_redacts_base64_url_safe_encoded_secret() {
    // URL-safe-no-pad is the form base64 takes inside JWTs and any
    // "URL-friendly" exfiltration channel. `"hunter2"` encodes to
    // `aHVudGVyMg` (no `=` padding) and must also collapse.
    let r = redactor_with(&[("k", "hunter2")]);
    let out = r.redact("token=aHVudGVyMg next").into_owned();
    assert_eq!(out, "token=*** next");
}

#[test]
fn redactor_redacts_hex_encoded_secret() {
    // Lowercase hex is the third common bypass vector, especially in
    // logs and CTF-style payloads. `"hunter2"` encodes to
    // `68756e74657232` and must collapse to the marker.
    let r = redactor_with(&[("k", "hunter2")]);
    let out = r.redact("hex: 68756e74657232 end").into_owned();
    assert_eq!(out, "hex: *** end");
}

#[test]
fn redacts_uppercase_hex_and_no_pad_base64() {
    let r = redactor_with(&[("k", "hunter2")]);
    assert_eq!(r.redact("x 68756E74657232 y"), "x *** y");
    // `aHVudGVyMg` is the no-pad form; the padded form is covered above.
    assert_eq!(r.redact("x aHVudGVyMg y"), "x *** y");
}

#[test]
fn redacts_base64_of_secret_embedded_at_every_offset() {
    let secret = "s3cr3t-token-value";
    let r = redactor_with(&[("k", secret)]);
    for prefix in ["", "A", "AB"] {
        let blob = format!("{prefix}{secret}trailing-bytes");
        for enc in [STANDARD.encode(&blob), URL_SAFE_NO_PAD.encode(&blob)] {
            let text = format!("data={enc}");
            let out = r.redact(&text);
            assert!(
                out.contains(REDACTION_MARKER),
                "offset {} not redacted: {out}",
                prefix.len()
            );
        }
    }
}

#[test]
fn redacts_percent_encoded_secret() {
    let r = redactor_with(&[("k", "p@ss word/1234")]);
    assert_eq!(r.redact("q=p%40ss%20word%2F1234&x=1"), "q=***&x=1");
    assert_eq!(r.redact("q=p%40ss%20word%2f1234"), "q=***");
}

#[test]
fn redacts_json_escaped_secret() {
    let r = redactor_with(&[("k", "line\"quoted\"secret")]);
    assert_eq!(
        r.redact(r#"{"a":"line\"quoted\"secret"}"#),
        r#"{"a":"***"}"#
    );
}

#[test]
fn multiline_secret_redacts_each_long_line() {
    let r = redactor_with(&[(
        "k",
        "-----BEGIN KEY-----\nabcdefghijkl\nshort\n-----END KEY-----",
    )]);
    let out = r.redact("leak: abcdefghijkl and short");
    assert_eq!(out, "leak: *** and short");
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
