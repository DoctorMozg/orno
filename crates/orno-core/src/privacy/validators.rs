//! Span merging, text replacement, and built-in email/Luhn validators.

use std::cmp::Reverse;
use std::ops::Range;

use super::engine::{MAX_LUHN_DIGITS, MIN_LUHN_DIGITS, Span};

pub(super) fn merge_spans(mut spans: Vec<Span>) -> Vec<Span> {
    // Earliest start, then longest span, then entity order determines the
    // placeholder. The full union is masked, even for a shorter losing span.
    spans.sort_unstable_by_key(|span| (span.start, Reverse(span.end), span.entity));
    let mut merged: Vec<Span> = Vec::new();
    for span in spans {
        if let Some(last) = merged.last_mut()
            && span.start < last.end
        {
            last.end = last.end.max(span.end);
        } else {
            merged.push(span);
        }
    }
    merged
}

pub(super) fn replace_spans(text: &str, spans: &[Span]) -> String {
    let mut output = String::with_capacity(text.len());
    let mut copied = 0;
    for span in spans {
        output.push_str(&text[copied..span.start]);
        output.push_str(span.entity.marker());
        copied = span.end;
    }
    output.push_str(&text[copied..]);
    output
}

pub(super) fn bounded_token(text: &str, start: usize, end: usize) -> bool {
    let adjoining = |c: char| c.is_alphanumeric() || matches!(c, '_' | '@');
    !text[..start].chars().next_back().is_some_and(adjoining)
        && !text[end..].chars().next().is_some_and(adjoining)
}

pub(super) fn valid_email(candidate: &str) -> bool {
    let Some((local, domain)) = candidate.split_once('@') else {
        return false;
    };
    let Some((_, tld)) = domain.rsplit_once('.') else {
        return false;
    };
    candidate.len() <= 254
        && local.len() <= 64
        && local.split('.').all(|part| !part.is_empty())
        && tld.len() >= 2
        && tld.bytes().all(|byte| byte.is_ascii_alphabetic())
        && domain.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && label.as_bytes()[0].is_ascii_alphanumeric()
                && label.as_bytes()[label.len() - 1].is_ascii_alphanumeric()
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        })
}

fn valid_luhn(candidate: &str) -> bool {
    let mut digits = candidate.bytes().filter(u8::is_ascii_digit).rev();
    let Some(check) = digits.next() else {
        return false;
    };
    let mut count = 1;
    let mut varied = false;
    let mut sum = check - b'0';
    for digit in digits {
        if count == MAX_LUHN_DIGITS {
            return false;
        }
        varied |= check != digit;
        let mut value = digit - b'0';
        if count % 2 == 1 {
            value *= 2;
            value -= if value > 9 { 9 } else { 0 };
        }
        sum += value;
        count += 1;
    }
    count >= MIN_LUHN_DIGITS && varied && sum.is_multiple_of(10)
}

pub(super) fn valid_luhn_span(text: &str, span: Range<usize>) -> bool {
    bounded_token(text, span.start, span.end) && valid_luhn(&text[span])
}
