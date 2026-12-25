//! Request headers of an agent.

use std::collections::BTreeMap;

use super::*;
use crate::pipeline::SecretString;

fn headers(entries: &[(&str, SecretString)]) -> BTreeMap<String, SecretString> {
    entries
        .iter()
        .map(|(k, v)| ((*k).to_string(), v.clone()))
        .collect()
}

#[rstest]
#[case::remote_http("http://api.example", "base_url")]
#[case::bad_scheme("ftp://api.example", "scheme `ftp`")]
#[case::userinfo("https://u:s3cr3t@api.example/v1", "credentials")]
#[case::user_only("https://s3cr3t@api.example/v1", "credentials")]
fn a_bad_base_url_is_rejected_without_quoting_it(#[case] url: &str, #[case] needle: &str) {
    let err = checks::check_endpoint("a", Some(url), &BTreeMap::new())
        .expect_err("url must be rejected")
        .to_string();
    assert!(err.contains("agent `a`") && err.contains(needle), "{err}");
    assert!(!err.contains(url), "the url may carry a secret: {err}");
    assert!(!err.contains("s3cr3t"), "{err}");
}

#[test]
fn a_bad_header_name_or_value_is_rejected_without_quoting_the_value() {
    let err = checks::check_endpoint(
        "a",
        None,
        &headers(&[
            ("Bad Header", "v".into()),
            ("X-Ok", SecretString::from("line\nbreak")),
        ]),
    )
    .expect_err("headers must be rejected")
    .to_string();
    assert!(
        err.contains("`Bad Header` is not a valid header name"),
        "{err}"
    );
    assert!(
        err.contains("header `X-Ok`") && !err.contains("break"),
        "{err}"
    );
}

#[test]
fn an_unresolved_secret_header_is_not_checked_yet() {
    checks::check_endpoint(
        "a",
        Some("https://api.example"),
        &headers(&[("Authorization", SecretString::secret("TOKEN"))]),
    )
    .expect("a reference has no text to check");
}
