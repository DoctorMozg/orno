//! Wire-level NDJSON redaction verification and alternate JSON spelling repair.

use std::borrow::Cow;
use std::fmt::Write as _;
use std::ops::Range;

use anyhow::{Context, Result};
use orno_core::events::RedactionSnapshot;
use orno_core::execution::sdk_protocol::EngineFrame;
use orno_core::middleware::privacy::Boundary;
use orno_core::script::ExternalReply;
use serde::Serialize;
use serde_json::Value;

pub(super) fn encode_reply(
    snapshot: &RedactionSnapshot<'_>,
    reply: &ExternalReply,
) -> Result<Option<Vec<u8>>> {
    encode_frame(
        snapshot,
        &EngineFrame::reply(reply.id, reply.ok, &reply.value),
        &["id", "ok", "type", "reply", "value"],
    )
}

/// Screen the actual NDJSON line while registration is ordered behind its admission.
pub(super) fn encode_frame(
    snapshot: &RedactionSnapshot<'_>,
    frame: &impl Serialize,
    fixed_metadata: &[&str],
) -> Result<Option<Vec<u8>>> {
    let mut line = serde_json::to_vec(frame).context("encoding SDK frame")?;
    line.push(b'\n');
    if snapshot.has_wire_match(&line, 0..line.len()) {
        // Fixed ASCII metadata appears verbatim in the canonical JSON.
        if fixed_metadata.iter().any(|value| {
            !snapshot.protect_json(&mut Value::String((*value).to_string()), Boundary::Identity)
        }) {
            return Ok(None);
        }
        let canonical = std::str::from_utf8(&line).expect("JSON is UTF-8");
        let Some(candidate) = repair_wire_line(snapshot, canonical) else {
            return Ok(None);
        };
        line = candidate;
    }
    Ok(Some(line))
}

fn repair_wire_line(snapshot: &RedactionSnapshot<'_>, canonical: &str) -> Option<Vec<u8>> {
    let mut shortest = None;
    for spelling in JsonSpelling::ALTERNATES {
        let Cow::Owned(alternate) = repair_json_spelling(snapshot, canonical, None, spelling)
        else {
            continue;
        };
        let alternate = alternate.into_bytes();
        if snapshot.has_wire_match(&alternate, 0..alternate.len()) {
            consider_marker_encodings(snapshot, &alternate, &mut shortest);
        } else if shorter(shortest.as_deref(), alternate.len()) {
            if alternate.len() == canonical.len() + 1 {
                // Every spelling change adds at least a byte.
                return Some(alternate);
            }
            shortest = Some(alternate);
        }
    }
    consider_marker_encodings(snapshot, canonical.as_bytes(), &mut shortest);
    consider_single_escapes(snapshot, canonical, &mut shortest);
    shortest
}

fn shorter(shortest: Option<&[u8]>, len: usize) -> bool {
    shortest.is_none_or(|line| len < line.len())
}

fn consider_single_escapes(
    snapshot: &RedactionSnapshot<'_>,
    canonical: &str,
    shortest: &mut Option<Vec<u8>>,
) {
    const MAX_SCALAR_CHOICES: usize = 16;
    // A single edit must touch the first match. Cap the number of full rescans.
    let Some(matched) = first_wire_match(snapshot, canonical.as_bytes()) else {
        return;
    };
    let sites = json_edit_sites(canonical, false, JsonSpelling::LowerEscape)
        .skip_while(|site| site.source < matched.start)
        .take_while(|site| site.source < matched.end)
        .take(MAX_SCALAR_CHOICES);
    let mut candidate = canonical.to_owned();
    let mut escape = String::new();
    for site in sites {
        let ch = site.scalar.expect("scalar escape site");
        let source = site.source..site.source + ch.len_utf8();
        for spelling in [JsonSpelling::LowerEscape, JsonSpelling::UpperEscape] {
            escape.clear();
            write_json_escape(&mut escape, ch, spelling);
            if !shorter(
                shortest.as_deref(),
                canonical.len() + escape.len() - source.len(),
            ) {
                continue;
            }
            candidate.replace_range(source.clone(), &escape);
            if !snapshot.has_wire_match(candidate.as_bytes(), 0..candidate.len()) {
                *shortest = Some(candidate.as_bytes().to_vec());
            }
            candidate.replace_range(
                site.source..site.source + escape.len(),
                &canonical[source.clone()],
            );
        }
    }
}

fn consider_marker_encodings(
    snapshot: &RedactionSnapshot<'_>,
    line: &[u8],
    shortest: &mut Option<Vec<u8>>,
) {
    if !shorter(shortest.as_deref(), line.len() + 5) {
        return;
    }
    let encoded = std::str::from_utf8(line).expect("JSON is UTF-8");
    let mut markers = encoded
        .match_indices("***")
        .filter_map(|(offset, marker)| {
            snapshot
                .has_wire_match(line, offset..offset + marker.len())
                .then_some(offset)
        })
        .collect::<Vec<_>>();
    let Some(&first) = markers.first() else {
        return;
    };
    let prefix = &encoded[..first];
    if snapshot.has_wire_match(prefix.as_bytes(), 0..prefix.len()) {
        return;
    }
    markers.push(line.len());
    let suffixes = markers
        .windows(2)
        .map(|pair| &encoded[pair[0] + 3..pair[1]]);

    // Asterisks only occur inside JSON strings. Each marker scalar has three spellings.
    let stars = ["*", r"\u002a", r"\u002A"];
    let spellings: [String; 27] = std::array::from_fn(|variant| {
        [
            stars[variant / 9],
            stars[variant / 3 % 3],
            stars[variant % 3],
        ]
        .concat()
    });
    if let Some(alternate) =
        independent_marker_spelling(snapshot, prefix, suffixes.clone(), &spellings)
        && shorter(shortest.as_deref(), alternate.len())
        && !snapshot.has_wire_match(&alternate, 0..alternate.len())
    {
        *shortest = Some(alternate);
    }
    // A later match can invalidate an earlier greedy choice. Try uniform spellings as a fallback.
    for spelling in &spellings[1..] {
        let len = line.len() + (spelling.len() - 3) * (markers.len() - 1);
        if !shorter(shortest.as_deref(), len) {
            continue;
        }
        let mut alternate = Vec::with_capacity(len);
        alternate.extend_from_slice(prefix.as_bytes());
        for suffix in suffixes.clone() {
            alternate.extend_from_slice(spelling.as_bytes());
            alternate.extend_from_slice(suffix.as_bytes());
        }
        if !snapshot.has_wire_match(&alternate, 0..alternate.len()) {
            *shortest = Some(alternate);
        }
    }
}

fn independent_marker_spelling<'a>(
    snapshot: &RedactionSnapshot<'_>,
    prefix: &str,
    suffixes: impl Iterator<Item = &'a str>,
    spellings: &[String],
) -> Option<Vec<u8>> {
    let mut candidate = prefix.as_bytes().to_vec();
    for suffix in suffixes {
        let start = candidate.len();
        let accepted = spellings.iter().any(|spelling| {
            candidate.truncate(start);
            candidate.extend_from_slice(spelling.as_bytes());
            candidate.extend_from_slice(suffix.as_bytes());
            !snapshot.has_wire_match(&candidate, start..candidate.len())
        });
        if !accepted {
            return None;
        }
    }
    Some(candidate)
}

#[derive(Clone, Copy)]
pub(super) enum JsonSpelling {
    LowerEscape,
    UpperEscape,
    Space,
}

impl JsonSpelling {
    pub(super) const ALTERNATES: [Self; 3] = [Self::Space, Self::LowerEscape, Self::UpperEscape];
}

struct JsonEdit {
    source: usize,
    wire: usize,
    scalar: Option<char>,
}

pub(super) fn repair_json_spelling<'a>(
    snapshot: &RedactionSnapshot<'_>,
    source: &'a str,
    quoted: Option<&str>,
    spelling: JsonSpelling,
) -> Cow<'a, str> {
    let bytes = quoted
        .map_or(source, |text| &text[1..text.len() - 1])
        .as_bytes();
    let mut sites = json_edit_sites(source, quoted.is_some(), spelling).peekable();
    let mut alternate = String::new();
    let mut copied = 0;
    let mut scanned = 0;
    while let Some(matched) = first_wire_match(snapshot, &bytes[scanned..]) {
        let start = scanned + matched.start;
        let end = scanned + matched.end;
        while sites
            .next_if(|site| site.wire < start || site.wire == start && site.scalar.is_none())
            .is_some()
        {}
        let Some(site) = sites.next_if(|site| site.wire < end) else {
            scanned = start + 1;
            continue;
        };
        if alternate.is_empty() {
            alternate.reserve(source.len());
        }
        alternate.push_str(&source[copied..site.source]);
        let width = if let Some(ch) = site.scalar {
            write_json_escape(&mut alternate, ch, spelling);
            ch.len_utf8()
        } else {
            alternate.push(' ');
            0
        };
        copied = site.source + width;
        scanned = site.wire + width;
    }
    if alternate.is_empty() {
        Cow::Borrowed(source)
    } else {
        alternate.push_str(&source[copied..]);
        Cow::Owned(alternate)
    }
}

fn write_json_escape(out: &mut String, ch: char, spelling: JsonSpelling) {
    for unit in ch.encode_utf16(&mut [0; 2]) {
        if matches!(spelling, JsonSpelling::UpperEscape) {
            write!(out, r"\u{unit:04X}").expect("write to String");
        } else {
            write!(out, r"\u{unit:04x}").expect("write to String");
        }
    }
}

fn first_wire_match(snapshot: &RedactionSnapshot<'_>, bytes: &[u8]) -> Option<Range<usize>> {
    if !snapshot.has_wire_match(bytes, 0..bytes.len()) {
        return None;
    }
    // Narrow to the first matching byte without repeatedly scanning the safe prefix.
    let mut start = 0;
    let mut limit = bytes.len();
    while limit - start > 1 {
        let mid = usize::midpoint(start, limit);
        if snapshot.has_wire_match(bytes, start..mid) {
            limit = mid;
        } else {
            start = mid;
        }
    }
    // Find the earliest end, then the last possible start of a match ending there.
    let tail = &bytes[start..];
    let mut end = 1;
    while !snapshot.has_wire_match(&tail[..end], 0..end) {
        end = end.saturating_mul(2).min(tail.len());
    }
    let mut lower = end / 2 + 1;
    while lower < end {
        let mid = usize::midpoint(lower, end);
        if snapshot.has_wire_match(&tail[..mid], 0..mid) {
            end = mid;
        } else {
            lower = mid + 1;
        }
    }
    let mut first = 0;
    let mut limit = end;
    while limit - first > 1 {
        let mid = usize::midpoint(first, limit);
        if snapshot.has_wire_match(&tail[mid..end], 0..end - mid) {
            first = mid;
        } else {
            limit = mid;
        }
    }
    Some(start + first..start + end)
}

fn json_edit_sites(
    source: &str,
    quoted: bool,
    spelling: JsonSpelling,
) -> impl Iterator<Item = JsonEdit> {
    let mut wire_offset = 0;
    let mut in_string = false;
    let mut escaped = false;
    let mut digits = 0;
    let mut at_token_boundary = false;
    source.char_indices().filter_map(move |(source, ch)| {
        let wire = wire_offset;
        // Compact JSON has already escaped all controls. Quoting it doubles quotes and slashes.
        wire_offset += ch.len_utf8() + usize::from(quoted && matches!(ch, '"' | '\\'));
        let punctuation = matches!(ch, '{' | '}' | '[' | ']' | ':' | ',' | '"');
        let can_space = !in_string && (at_token_boundary || punctuation);
        let mut scalar = None;
        if digits > 0 {
            digits -= 1;
        } else if std::mem::take(&mut escaped) {
            if ch == 'u' {
                digits = 4;
            }
        } else if ch == '"' {
            in_string = !in_string;
        } else if in_string {
            escaped = ch == '\\';
            if !escaped {
                scalar = Some(ch);
            }
        }
        at_token_boundary = !in_string && punctuation;
        match spelling {
            JsonSpelling::Space => can_space.then_some(JsonEdit {
                source,
                wire,
                scalar: None,
            }),
            _ => scalar.map(|ch| JsonEdit {
                source,
                wire,
                scalar: Some(ch),
            }),
        }
    })
}
