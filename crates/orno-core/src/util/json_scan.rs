//! Pure JSON document scanner and wire-exact value comparison shared by MCP
//! reply flattening and MCP feedback privacy verification.

use std::collections::{BTreeMap, HashSet};
use std::ops::Range;

use serde::de::{
    Deserialize, DeserializeOwned, Error as _, IgnoredAny, MapAccess, SeqAccess, Visitor,
};
use serde_json::value::RawValue;
use serde_json::{Deserializer, Value};

pub(crate) struct JsonDocument {
    pub(crate) range: Range<usize>,
    pub(crate) value: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JsonScanError {
    Malformed,
    Limit,
}

pub(crate) fn matches_structured_copy(text: &str, structured: &Value) -> bool {
    match structured {
        Value::Object(object) => serde_json::from_str::<BTreeMap<String, &RawValue>>(text)
            .is_ok_and(|raw| {
                raw.len() == object.len()
                    && object.iter().all(|(key, value)| {
                        raw.get(key)
                            .is_some_and(|raw| matches_structured_copy(raw.get(), value))
                    })
            }),
        Value::Array(array) => serde_json::from_str::<Vec<&RawValue>>(text).is_ok_and(|raw| {
            raw.len() == array.len()
                && raw
                    .iter()
                    .zip(array)
                    .all(|(raw, value)| matches_structured_copy(raw.get(), value))
        }),
        Value::Number(number) => {
            let rendered = number.to_string();
            text == rendered
                || exact_decimal(text)
                    .is_some_and(|decimal| exact_decimal(&rendered).as_ref() == Some(&decimal))
        },
        _ => serde_json::from_str::<Value>(text).is_ok_and(|raw| raw == *structured),
    }
}

fn exact_decimal(text: &str) -> Option<(bool, String, i64)> {
    // Compare coefficient and scale before Value decoding can round the wire digits.
    let (negative, unsigned) = text
        .strip_prefix('-')
        .map_or((false, text), |rest| (true, rest));
    let (mantissa, exponent) = match unsigned.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i64>().ok()?),
        None => (unsigned, 0),
    };
    let (integer, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if integer.is_empty()
        || !integer
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let digits = format!("{integer}{fraction}");
    let significant = digits.trim_start_matches('0').trim_end_matches('0');
    if significant.is_empty() {
        return Some((false, String::new(), 0));
    }
    let trailing = i64::try_from(digits.len() - digits.trim_end_matches('0').len()).ok()?;
    let scale = exponent
        .checked_sub(i64::try_from(fraction.len()).ok()?)?
        .checked_add(trailing)?;
    Some((negative, significant.to_owned(), scale))
}

pub(crate) fn scan_json_documents(
    text: &str,
    strict: bool,
    mut visit: impl FnMut(JsonDocument) -> bool,
) -> Result<bool, JsonScanError> {
    let mut visit_unique = |range: Range<usize>, value| {
        visit_unique_document(text, JsonDocument { range, value }, strict, &mut visit)
    };
    let mut offset = 0;
    // Charge bytes read by both decoders, including failed attempts at
    // overlapping openers. Line checks and successful spans are disjoint.
    let mut scan_bytes = text.len().saturating_mul(8);
    while offset < text.len() {
        let rest = &text[offset..];
        if offset == 0 || text.as_bytes()[offset - 1] == b'\n' {
            let line = rest.split('\n').next().unwrap_or_default();
            // Agent feedback can wrap an already-prefixed tool error.
            let body = line.trim_start_matches("error: ");
            let candidate = body.trim();
            match serde_json::from_str(candidate) {
                Ok(value) => {
                    let start =
                        offset + (line.len() - body.len()) + (body.len() - body.trim_start().len());
                    if visit_unique(start..start + candidate.len(), value)? {
                        return Ok(true);
                    }
                    offset += line.len() + 1;
                    continue;
                },
                Err(_) if serde_json::from_str::<IgnoredAny>(candidate).is_ok() => {
                    if strict {
                        return Err(JsonScanError::Malformed);
                    }
                    offset += line.len() + 1;
                    continue;
                },
                Err(_) => {},
            }
        }
        let Some(next) = rest.find(['\n', '{', '[']) else {
            break;
        };
        offset += next;
        if text.as_bytes()[offset] == b'\n' {
            offset += 1;
            continue;
        }
        // Objects and arrays have self-delimiting boundaries, even when
        // surrounded by prose or spread over multiple MCP content blocks.
        let remaining = &text[offset..];
        if let Some((value, length)) = scan_prefix::<Value>(remaining, &mut scan_bytes)? {
            let end = offset + length;
            if visit_unique(offset..end, value)? {
                return Ok(true);
            }
            offset = end;
        } else if let Some((_, length)) = scan_prefix::<IgnoredAny>(remaining, &mut scan_bytes)? {
            // A document outside Value's range cannot safely use text rules alone.
            if strict {
                return Err(JsonScanError::Malformed);
            }
            offset += length;
        } else {
            offset += 1;
        }
    }
    Ok(false)
}

fn visit_unique_document(
    text: &str,
    document: JsonDocument,
    strict: bool,
    visit: &mut impl FnMut(JsonDocument) -> bool,
) -> Result<bool, JsonScanError> {
    match check_unique_keys(&text[document.range.clone()], &document.value) {
        Ok(()) => Ok(visit(document)),
        Err(err) if strict => Err(err),
        Err(_) => Ok(false),
    }
}

pub(crate) fn scan_prefix<T: DeserializeOwned>(
    text: &str,
    scan_bytes: &mut usize,
) -> Result<Option<(T, usize)>, JsonScanError> {
    let supplied = text.len().min(*scan_bytes);
    let mut reader = &text.as_bytes()[..supplied];
    let mut stream = Deserializer::from_reader(&mut reader).into_iter::<T>();
    let result = stream.next().and_then(Result::ok);
    let length = stream.byte_offset();
    let consumed = supplied - reader.len();
    *scan_bytes -= consumed;
    if result.is_none() && *scan_bytes == 0 && consumed < text.len() {
        return Err(JsonScanError::Limit);
    }
    Ok(result.map(|value| (value, length)))
}

fn check_unique_keys(text: &str, value: &Value) -> Result<(), JsonScanError> {
    if value.is_object() || value.is_array() {
        // Value keeps the last duplicate key; a pointer might have matched
        // only an earlier member. Reject ambiguity before any policy decision.
        serde_json::from_str::<UniqueKeys>(text).map_err(|_| JsonScanError::Malformed)?;
    }
    Ok(())
}

struct UniqueKeys;

impl<'de> Deserialize<'de> for UniqueKeys {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(Self)
    }
}

impl<'de> Visitor<'de> for UniqueKeys {
    type Value = Self;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("JSON with unique object member names")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self, A::Error> {
        let mut keys = HashSet::new();
        while let Some(key) = map.next_key::<String>()? {
            if !keys.insert(key) {
                return Err(A::Error::custom("duplicate JSON member name"));
            }
            map.next_value::<Self>()?;
        }
        Ok(self)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self, A::Error> {
        while seq.next_element::<Self>()?.is_some() {}
        Ok(self)
    }

    fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<Self, E> {
        Ok(self)
    }
}

pub(crate) fn same_json_shape(original: &Value, candidate: &Value) -> bool {
    match (original, candidate) {
        (Value::Object(left), Value::Object(right)) => {
            left.len() == right.len()
                && left.iter().all(|(key, value)| {
                    right
                        .get(key)
                        .is_some_and(|other| same_json_shape(value, other))
                })
        },
        (Value::Array(left), Value::Array(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(value, other)| same_json_shape(value, other))
        },
        _ => std::mem::discriminant(original) == std::mem::discriminant(candidate),
    }
}
