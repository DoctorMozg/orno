use super::*;
use std::io::Write;
use tempfile::NamedTempFile;

/// Write `body` to a temp file and parse it through `read_dotenv`,
/// returning the parsed (key, value) pairs.
fn parse(body: &str) -> Result<Vec<(String, String)>> {
    let mut tmp = NamedTempFile::new().expect("temp file");
    tmp.write_all(body.as_bytes()).expect("write");
    read_dotenv(tmp.path(), DotenvSource::Secrets)
}

#[test]
fn plain_key_value_lines_parse() {
    let out = parse("FOO=bar\nBAZ=qux\n").expect("parse");
    assert_eq!(
        out,
        vec![
            ("FOO".to_string(), "bar".to_string()),
            ("BAZ".to_string(), "qux".to_string()),
        ]
    );
}

#[test]
fn full_line_comments_and_blank_lines_are_skipped() {
    let out = parse("# comment\n\nFOO=bar\n# another\n").expect("parse");
    assert_eq!(out, vec![("FOO".to_string(), "bar".to_string())]);
}

#[test]
fn export_prefix_is_stripped() {
    let out = parse("export FOO=bar\nexport BAZ=qux\n").expect("parse");
    assert_eq!(
        out,
        vec![
            ("FOO".to_string(), "bar".to_string()),
            ("BAZ".to_string(), "qux".to_string()),
        ]
    );
}

#[test]
fn double_quoted_value_strips_quotes_and_preserves_internal_whitespace() {
    let out = parse("FOO=\"  spaced value  \"\n").expect("parse");
    assert_eq!(
        out,
        vec![("FOO".to_string(), "  spaced value  ".to_string())]
    );
}

#[test]
fn single_quoted_value_strips_quotes_and_preserves_internal_hash() {
    let out = parse("FOO='val#with#hash'\n").expect("parse");
    assert_eq!(out, vec![("FOO".to_string(), "val#with#hash".to_string())]);
}

#[test]
fn quoted_value_may_be_followed_by_inline_comment() {
    let out = parse("FOO=\"value\" # trailing comment\n").expect("parse");
    assert_eq!(out, vec![("FOO".to_string(), "value".to_string())]);
}

#[test]
fn unquoted_inline_comment_strips_at_first_space_hash() {
    let out = parse("FOO=bar # this is a comment\n").expect("parse");
    assert_eq!(out, vec![("FOO".to_string(), "bar".to_string())]);
}

#[test]
fn unquoted_value_keeps_internal_hash_without_preceding_whitespace() {
    // A value like `pa#word` has no space before the `#`, so the
    // `#` is part of the value, not the start of a comment.
    let out = parse("FOO=pa#word\n").expect("parse");
    assert_eq!(out, vec![("FOO".to_string(), "pa#word".to_string())]);
}

#[test]
fn empty_value_is_empty_string() {
    let out = parse("FOO=\n").expect("parse");
    assert_eq!(out, vec![("FOO".to_string(), String::new())]);
}

#[test]
fn value_area_that_is_only_a_comment_yields_empty_string() {
    let out = parse("FOO=  # only comment\n").expect("parse");
    assert_eq!(out, vec![("FOO".to_string(), String::new())]);
}

#[test]
fn unterminated_double_quote_is_rejected() {
    let err = parse("FOO=\"unterminated\n").expect_err("must error");
    let msg = format!("{err:#}");
    assert!(
        msg.contains("unterminated double-quoted"),
        "unexpected error: {msg}"
    );
    assert!(msg.contains("FOO"), "must name the offending key: {msg}");
}

#[test]
fn unterminated_single_quote_is_rejected() {
    let err = parse("FOO='unterminated\n").expect_err("must error");
    let msg = format!("{err:#}");
    assert!(
        msg.contains("unterminated single-quoted"),
        "unexpected error: {msg}"
    );
}

#[test]
fn trailing_content_after_closing_quote_is_rejected() {
    let err = parse("FOO=\"value\" garbage\n").expect_err("must error");
    let msg = format!("{err:#}");
    assert!(msg.contains("trailing content"), "unexpected error: {msg}");
}

#[test]
fn missing_equals_sign_is_rejected_with_line_number() {
    let err = parse("FOO\n").expect_err("must error");
    let msg = format!("{err:#}");
    assert!(msg.contains("line 1"), "must include line number: {msg}");
    assert!(msg.contains("KEY=VAL"), "must show expected form: {msg}");
}

#[test]
fn parse_errors_never_echo_file_content() {
    for body in ["hunter2-no-equals\n", "FOO=\"value\" hunter2-tail\n"] {
        let msg = format!("{:#}", parse(body).expect_err("must error"));
        assert!(!msg.contains("hunter2"), "secret content leaked: {msg}");
    }
}

#[test]
fn empty_key_is_rejected() {
    let err = parse("=value\n").expect_err("must error");
    let msg = format!("{err:#}");
    assert!(msg.contains("empty key"), "unexpected error: {msg}");
}

#[test]
fn value_with_equals_sign_inside_keeps_after_first_equals() {
    let out = parse("FOO=key=value=more\n").expect("parse");
    assert_eq!(out, vec![("FOO".to_string(), "key=value=more".to_string())]);
}

#[test]
fn quoted_value_may_contain_equals_sign() {
    let out = parse("FOO=\"a=b=c\"\n").expect("parse");
    assert_eq!(out, vec![("FOO".to_string(), "a=b=c".to_string())]);
}

#[test]
fn export_prefix_combines_with_quoted_value() {
    let out = parse("export TOKEN=\"sk-abc-123\"\n").expect("parse");
    assert_eq!(out, vec![("TOKEN".to_string(), "sk-abc-123".to_string())]);
}

#[cfg(unix)]
#[test]
fn parse_dotenv_checks_permissions_before_reading_content() {
    // F13 regression: the permission check must run BEFORE bytes are loaded
    // into memory. We verify this by creating a file with a secret value and
    // world-readable permissions, then asserting the function returns an error
    // rather than parsing the content.
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::TempDir::new().expect("create tempdir");
    let path = dir.path().join(".env");
    std::fs::write(&path, "SECRET=hunter2\n").expect("write env file");
    // Set world-readable (0o644) so the permission check fires.
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644))
        .expect("set permissions");

    let err = read_dotenv(&path, DotenvSource::Secrets)
        .expect_err("world-readable file must be rejected");
    // The error message should contain the remediation hint from the existing error path.
    let msg = format!("{err}");
    assert!(
        msg.contains("chmod") || msg.contains("permission") || msg.contains("readable"),
        "error must mention the permission problem, got: {msg}",
    );
}
