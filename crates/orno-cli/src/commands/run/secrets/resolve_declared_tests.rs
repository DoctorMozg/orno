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

#[test]
fn resolve_declared_with_injects_env_and_applies_precedence() {
    let env_file = write_secrets_file("FROM_ENV=from-file\nSECRET_KEY=from-env-file\n");
    let sec_file = write_secrets_file("SECRET_KEY=from-secrets-file\n");
    let flags = RunFlags {
        env_files: vec![env_file.path().to_path_buf()],
        secrets_files: vec![sec_file.path().to_path_buf()],
        inline_env: vec!["FROM_INLINE=inline-val".to_string()],
        ..RunFlags::default()
    };
    let inputs = resolve_declared_with(
        &names(&["FROM_HOST", "FROM_ENV", "FROM_INLINE"]),
        &names(&["SECRET_KEY", "HOST_SECRET"]),
        &flags,
        |name| match name {
            "FROM_HOST" => Some("host-val".to_string()),
            "FROM_ENV" => Some("host-shadowed".to_string()),
            "FROM_INLINE" => Some("host-inline-shadowed".to_string()),
            "HOST_SECRET" => Some("host-sec".to_string()),
            "SECRET_KEY" => Some("host-sec-shadowed".to_string()),
            _ => None,
        },
    )
    .expect("injected env resolution succeeds");

    assert_eq!(
        inputs.env.get("FROM_HOST").map(String::as_str),
        Some("host-val")
    );
    assert_eq!(
        inputs.env.get("FROM_ENV").map(String::as_str),
        Some("from-file")
    );
    assert_eq!(
        inputs.env.get("FROM_INLINE").map(String::as_str),
        Some("inline-val")
    );
    assert_eq!(
        inputs.secrets.get("HOST_SECRET").map(String::as_str),
        Some("host-sec")
    );
    assert_eq!(
        inputs.secrets.get("SECRET_KEY").map(String::as_str),
        Some("from-secrets-file")
    );
}
