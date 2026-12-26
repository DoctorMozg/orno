use super::network::extract_network_urls;
use rstest::rstest;
use serde_json::{Value, json};

fn found(args: &Value) -> Vec<String> {
    extract_network_urls(args)
        .iter()
        .map(|u| u.as_str().to_string())
        .collect()
}

#[rstest]
#[case::conventional_key(json!({ "endpoint": "https://api.example.com/data" }), &["https://api.example.com/data"])]
#[case::unconventional_key(json!({ "my_url": "https://api.example.com/data" }), &["https://api.example.com/data"])]
#[case::uppercase_scheme(json!({ "x": "HTTP://Example.com/a" }), &["http://example.com/a"])]
#[case::nested_object(json!({ "req": { "opts": { "dest": "http://169.254.169.254/" } } }), &["http://169.254.169.254/"])]
#[case::inside_array(json!({ "hosts": ["http://a.test/", "plain", "https://b.test/"] }), &["http://a.test/", "https://b.test/"])]
#[case::non_http_under_url_key(json!({ "url": "file:///etc/passwd" }), &["file:///etc/passwd"])]
#[case::non_http_under_other_key(json!({ "note": "file:///etc/passwd" }), &[])]
#[case::no_urls(json!({ "name": "foo", "count": 42, "flag": true }), &[])]
#[case::primitive_args(json!("just a string"), &[])]
fn urls_are_found_at_any_depth(#[case] args: Value, #[case] expected: &[&str]) {
    assert_eq!(found(&args), expected);
}
