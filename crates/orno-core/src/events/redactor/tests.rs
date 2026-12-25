mod delta;
mod encodings;
mod late_registration;
mod markers;
#[cfg(feature = "mcp-auth")]
mod oauth;
mod text;

use super::*;
use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use rstest::rstest;
use serde_json::{Map, json};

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
