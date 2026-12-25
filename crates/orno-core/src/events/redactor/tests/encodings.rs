//! Encoded forms of a secret.

use super::*;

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
