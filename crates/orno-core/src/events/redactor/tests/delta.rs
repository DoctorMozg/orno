//! Redaction of streamed text, whatever the chunk boundaries.

use super::*;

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
