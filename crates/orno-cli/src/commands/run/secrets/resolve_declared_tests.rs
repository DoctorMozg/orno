use super::*;
use std::io::Write;
use tempfile::NamedTempFile;

fn names(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| (*s).to_string()).collect()
}

/// `tempfile` creates files with mode 0600 on Unix, which
/// `--secrets-file` requires.
fn write_secrets_file(body: &str) -> NamedTempFile {
    let mut tmp = NamedTempFile::new().expect("temp file");
    tmp.write_all(body.as_bytes()).expect("write");
    tmp
}

#[test]
fn secrets_file_undeclared_key_bails() {
    // A typo in the secrets file must not silently widen the secret surface.
    let tmp = write_secrets_file("EXTRA=value\nDECLARED=real\n");
    let flags = RunFlags {
        secrets_files: vec![tmp.path().to_path_buf()],
        ..RunFlags::default()
    };

    let err = resolve_declared(&[], &names(&["DECLARED"]), &flags)
        .expect_err("must reject undeclared key");
    let msg = format!("{err:#}");
    assert!(msg.contains("EXTRA"), "must name the offending key: {msg}");
    assert!(
        msg.contains("not declared"),
        "must explain why the key is rejected: {msg}",
    );
}

#[test]
fn secrets_file_declared_key_succeeds() {
    let tmp = write_secrets_file("DECLARED=real\n");
    let flags = RunFlags {
        secrets_files: vec![tmp.path().to_path_buf()],
        ..RunFlags::default()
    };

    let inputs = resolve_declared(&[], &names(&["DECLARED"]), &flags).expect("must succeed");
    assert_eq!(
        inputs.secrets.get("DECLARED").map(String::as_str),
        Some("real"),
    );
    assert!(
        !inputs.env.contains_key("DECLARED"),
        "declared secret must not leak into env: {:?}",
        inputs.env,
    );
}

#[test]
fn a_secret_on_the_command_line_is_refused() {
    let flags = RunFlags {
        inline_env: vec!["DECLARED=real".to_string()],
        ..RunFlags::default()
    };

    let err = resolve_declared(&[], &names(&["DECLARED"]), &flags)
        .expect_err("argv must not carry a secret");
    assert!(format!("{err:#}").contains("--secrets-file"), "{err:#}");
}
