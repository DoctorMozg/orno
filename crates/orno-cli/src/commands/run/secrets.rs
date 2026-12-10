//! Env and secrets resolution: dotenv parsing, inline `-e KEY=VAL`
//! handling, and `resolve_declared`, which builds the two disjoint value
//! maps a script run receives.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;

use anyhow::{Context, Result, anyhow, bail};

use orno_core::pipeline::secret::opaque_env_value;
use orno_core::pipeline::{PipelineSpec, credential_env_key};

use super::RunFlags;

/// Values for the names a script declares in `export const env` and
/// `export const secrets`.
#[derive(Debug, Default)]
pub(crate) struct ResolvedInputs {
    pub env: BTreeMap<String, String>,
    pub secrets: BTreeMap<String, String>,
}

/// Resolve `env` and `secrets` per the documented precedence order.
///
/// - `env`: the process environment for `env_names` < `--env-file` (later
///   files shadow earlier) < `-e KEY=VAL` (last flag wins).
/// - `secrets`: the process environment for `secret_names` <
///   `--secrets-file` (later files shadow earlier).
///
/// Classification is by name. A binding whose key is declared in
/// `secret_names` always lands in `secrets`, even when it arrives via an
/// env file. A secret on `-e` is refused outright: `argv` leaks into
/// `HISTFILE` and `ps`.
pub(crate) fn resolve_declared(
    env_names: &[String],
    secret_names: &[String],
    flags: &RunFlags,
) -> Result<ResolvedInputs> {
    let declared_secrets: HashSet<&str> = secret_names.iter().map(String::as_str).collect();
    let declared_env: HashSet<&str> = env_names.iter().map(String::as_str).collect();

    let mut env: BTreeMap<String, String> = BTreeMap::new();
    let mut secrets: BTreeMap<String, String> = BTreeMap::new();

    for name in env_names {
        if let Ok(val) = std::env::var(name) {
            env.insert(name.clone(), val);
        }
    }

    for name in secret_names {
        if let Ok(val) = std::env::var(name) {
            secrets.insert(name.clone(), val);
        }
    }

    for file in &flags.env_files {
        for (k, v) in parse_dotenv(file)? {
            if declared_secrets.contains(k.as_str()) {
                secrets.insert(k, v);
            } else if declared_env.contains(k.as_str()) {
                env.insert(k, v);
            } else {
                // A shared .env file often holds keys for other tools, so this is not fatal.
                tracing::warn!(
                    env.file = %file.display(),
                    env.name = %k,
                    "`--env-file` key is not declared in `export const env` or `secrets`; ignoring it"
                );
            }
        }
    }

    for file in &flags.secrets_files {
        for (k, v) in parse_dotenv(file)? {
            if !declared_secrets.contains(k.as_str()) {
                bail!(
                    "`--secrets-file` `{}` contains key `{k}` which is not declared \
                     in the script's `export const secrets`; add `{k}` there \
                     or remove it from the secrets file",
                    file.display(),
                );
            }
            secrets.insert(k, v);
        }
    }

    for item in &flags.inline_env {
        let (k, v) = parse_inline_env(item)?;
        if declared_secrets.contains(k.as_str()) {
            bail!("refusing to accept secret `{k}` via `-e`; use `--secrets-file` instead");
        }
        if !declared_env.contains(k.as_str()) {
            bail!(
                "`-e {k}=...` names a variable the script does not declare; add `{k}` to `export const env`"
            );
        }
        env.insert(k, v);
    }

    Ok(ResolvedInputs { env, secrets })
}

fn parse_inline_env(s: &str) -> Result<(String, String)> {
    let (k, v) = s
        .split_once('=')
        .ok_or_else(|| anyhow!("`-e` argument is not in `KEY=VAL` form"))?;
    if k.is_empty() {
        bail!("empty key in `-e` argument");
    }
    if v.is_empty() {
        tracing::warn!(key = %k, "empty value for `-e {k}=` — did you mean to unset this variable?");
    }
    Ok((k.to_string(), v.to_string()))
}

/// Declared secrets, the API keys of the providers this pipeline uses, the
/// credential-looking literals in the spec and `bash_env.pass` values, so
/// credentials that were never declared as secrets are still redacted.
pub(crate) fn redaction_values(
    spec: &PipelineSpec,
    secrets: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    redaction_values_with(spec, secrets, |name| std::env::var(name).ok())
}

/// [`redaction_values`] reading provider keys and passed variables through `lookup`.
pub(crate) fn redaction_values_with(
    spec: &PipelineSpec,
    secrets: &BTreeMap<String, String>,
    lookup: impl Fn(&str) -> Option<String>,
) -> BTreeMap<String, String> {
    let providers = spec.agents.values().map(|a| a.provider.as_str());
    let mut out = provider_key_values(secrets, providers, &lookup);
    for (key, value) in spec.literal_credentials() {
        out.entry(key).or_insert(value);
    }
    for (name, value) in bash_pass_values(spec, &lookup) {
        // A declared secret may share the name yet hold another value; the shell gets this one.
        if out.get(&name).is_some_and(|existing| *existing != value) {
            out.insert(format!("bash_env.pass.{name}"), value);
        } else {
            out.entry(name).or_insert(value);
        }
    }
    out
}

/// Values of the agents' `bash_env.pass` names that look like credentials: a
/// credential-shaped name, or an opaque value under any name.
pub(crate) fn bash_pass_values(
    spec: &PipelineSpec,
    lookup: impl Fn(&str) -> Option<String>,
) -> BTreeMap<String, String> {
    let names: BTreeSet<&str> = spec
        .agents
        .values()
        .flat_map(|agent| agent.policy.bash_env.pass.iter().map(String::as_str))
        .collect();
    names
        .into_iter()
        .filter_map(|name| {
            let value = lookup(name)?;
            (credential_env_key(name) || opaque_env_value(&value))
                .then(|| (name.to_string(), value))
        })
        .collect()
}

pub(crate) fn provider_key_values<'a>(
    secrets: &BTreeMap<String, String>,
    providers: impl Iterator<Item = &'a str>,
    lookup: impl Fn(&str) -> Option<String>,
) -> BTreeMap<String, String> {
    let mut out = secrets.clone();
    for env_name in providers.filter_map(orno_core::llm::provider_api_key_env) {
        if let Some(value) = lookup(env_name) {
            out.entry(env_name.to_string()).or_insert(value);
        }
    }
    out
}

/// Dotenv parser supporting the dialect features common to bash-style
/// `.env` files: `KEY=VAL` per line, blank lines and full-line `#`
/// comments skipped, optional `export` prefix stripped, double-quoted
/// or single-quoted values (literal contents, no escape processing),
/// and inline `# comment` after an unquoted value when preceded by
/// whitespace. Variable expansion (`$OTHER`) is intentionally not
/// supported — the parser must not silently change a secret literal.
/// Later duplicate keys within the same file win on the consumer side
/// via `BTreeMap::insert`.
pub(super) fn parse_dotenv(path: &Path) -> Result<Vec<(String, String)>> {
    // Refuse to read an env file whose mode allows group/other access:
    // a secrets-bearing dotenv must be 0600 so a co-tenant on a shared
    // host cannot tail it. The check is Unix-only — Windows ACLs do not
    // map cleanly onto a `mode_t` and a plain bitmask check would either
    // misclassify or impose a meaningless invariant. Operators on
    // Windows are responsible for ACL hygiene out-of-band.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(path)
            .with_context(|| format!("checking permissions of env file `{}`", path.display()))?
            .permissions()
            .mode();
        if mode & 0o077 != 0 {
            anyhow::bail!(
                "env file `{}` has permissions {:#o} — secrets files must be 0600 \
                 (run: chmod 600 {})",
                path.display(),
                mode & 0o777,
                path.display()
            );
        }
    }

    let contents = std::fs::read_to_string(path)
        .with_context(|| format!("reading env file `{}`", path.display()))?;

    // Strip a leading UTF-8 BOM (`U+FEFF`). Some Windows editors prepend
    // one when saving a file as UTF-8; leaving it in front of the first
    // line would make the first key parse as `\u{FEFF}KEY`, which the
    // runner then routes to the wrong env entry.
    let stripped = contents.strip_prefix('\u{FEFF}').unwrap_or(&contents);

    let mut out = Vec::new();
    for (lineno, raw) in stripped.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        // Strip the optional `export ` prefix (literal — a single ASCII
        // space). Other whitespace (e.g. tabs) between `export` and the
        // key is uncommon in real .env files and easy to flag as the
        // user's typo by failing the `KEY=VAL` parse below.
        let body = line.strip_prefix("export ").unwrap_or(line).trim_start();
        let (k, raw_value) = body.split_once('=').ok_or_else(|| {
            anyhow!(
                "`{}` line {}: expected `KEY=VAL`",
                path.display(),
                lineno + 1,
            )
        })?;
        let key = k.trim();
        if key.is_empty() {
            bail!("`{}` line {}: empty key", path.display(), lineno + 1);
        }
        let value = parse_dotenv_value(raw_value).with_context(|| {
            format!(
                "`{}` line {}: malformed value for `{key}`",
                path.display(),
                lineno + 1,
            )
        })?;
        out.push((key.to_string(), value));
    }
    Ok(out)
}

/// Decode the right-hand side of a `KEY=VAL` line according to the
/// dotenv dialect documented on `parse_dotenv`. Single- and
/// double-quoted forms are literal — no escape sequences are
/// interpreted, so a secret containing `\n` round-trips byte-for-byte.
fn parse_dotenv_value(raw: &str) -> Result<String> {
    let trimmed = raw.trim_start();
    // Empty value, or value area is only an inline comment.
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return Ok(String::new());
    }

    if let Some(rest) = trimmed.strip_prefix('"') {
        let end = rest
            .find('"')
            .ok_or_else(|| anyhow!("unterminated double-quoted value"))?;
        let value = &rest[..end];
        let tail = rest[end + 1..].trim_start();
        if !tail.is_empty() && !tail.starts_with('#') {
            bail!("trailing content after closing double-quote");
        }
        return Ok(value.to_string());
    }
    if let Some(rest) = trimmed.strip_prefix('\'') {
        let end = rest
            .find('\'')
            .ok_or_else(|| anyhow!("unterminated single-quoted value"))?;
        let value = &rest[..end];
        let tail = rest[end + 1..].trim_start();
        if !tail.is_empty() && !tail.starts_with('#') {
            bail!("trailing content after closing single-quote");
        }
        return Ok(value.to_string());
    }

    // Unquoted value. An inline comment starts at the first whitespace
    // followed by `#`; a `#` directly inside the token (e.g. a password
    // with `#` characters) is preserved.
    let cut = trimmed
        .find(" #")
        .or_else(|| trimmed.find("\t#"))
        .unwrap_or(trimmed.len());
    Ok(trimmed[..cut].trim_end().to_string())
}

#[cfg(test)]
mod parse_dotenv_tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    /// Write `body` to a temp file and parse it through `parse_dotenv`,
    /// returning the parsed (key, value) pairs.
    fn parse(body: &str) -> Result<Vec<(String, String)>> {
        let mut tmp = NamedTempFile::new().expect("temp file");
        tmp.write_all(body.as_bytes()).expect("write");
        parse_dotenv(tmp.path())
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

        let err = parse_dotenv(&path).expect_err("world-readable file must be rejected");
        // The error message should contain the remediation hint from the existing error path.
        let msg = format!("{err}");
        assert!(
            msg.contains("chmod") || msg.contains("permission") || msg.contains("readable"),
            "error must mention the permission problem, got: {msg}",
        );
    }
}

#[cfg(test)]
mod provider_key_tests {
    use super::*;

    #[test]
    fn env_keys_of_used_providers_join_the_redaction_set() {
        let lookup = |n: &str| match n {
            "OPENAI_API_KEY" => Some("sk-from-env".to_string()),
            "ANTHROPIC_API_KEY" => Some("unused-provider-key".to_string()),
            _ => None,
        };
        let declared = BTreeMap::from([("OWN".to_string(), "own-secret".to_string())]);
        let out = provider_key_values(&declared, ["openai", "ollama"].into_iter(), lookup);
        assert_eq!(
            out.get("OPENAI_API_KEY").map(String::as_str),
            Some("sk-from-env")
        );
        assert_eq!(out.get("OWN").map(String::as_str), Some("own-secret"));
        assert!(
            !out.contains_key("ANTHROPIC_API_KEY"),
            "only used providers"
        );
    }
}

#[cfg(test)]
mod header_redaction_tests {
    use super::*;

    fn spec_with_headers(headers: &[(&str, serde_json::Value)]) -> PipelineSpec {
        let headers: serde_json::Map<String, serde_json::Value> = headers
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect();
        let value = serde_json::json!({
            "budget": { "max_agent_calls": 1, "timeout_secs": 60 },
            "agents": { "a": {
                "model": "m", "provider": "ollama", "headers": headers,
                "policy": {
                    "max_iterations": 1, "max_total_tokens": 1, "max_tool_calls": 0,
                    "max_subagent_depth": 0, "allow_mutations": false,
                    "allow_network": false, "on_parse_error": "fail"
                }
            } }
        });
        PipelineSpec::from_plan_value(value, &["TENANT".to_string()]).expect("spec is valid")
    }

    #[test]
    fn literal_agent_header_values_join_the_redaction_set() {
        let spec = spec_with_headers(&[
            ("X-Literal", serde_json::json!("literal-hdr-value")),
            ("X-Ref", serde_json::json!({ "$secret": "TENANT" })),
        ]);

        let values = redaction_values(&spec, &BTreeMap::new());

        assert!(values.values().any(|v| v == "literal-hdr-value"));
        assert!(
            !values.keys().any(|k| k.contains("X-Ref")),
            "a reference is covered through the secret it names: {values:?}"
        );
    }

    #[test]
    fn redactor_scrubs_a_literal_header_value_from_event_text() {
        let spec = spec_with_headers(&[("X-Literal", serde_json::json!("literal-hdr-value"))]);
        let redactor = orno_core::events::Redactor::new(&redaction_values(&spec, &BTreeMap::new()));

        let redacted = redactor.redact("upstream said: bad header literal-hdr-value");

        assert!(!redacted.contains("literal-hdr-value"), "{redacted}");
    }
}

#[cfg(test)]
mod resolve_declared_tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    fn names(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    /// `tempfile` creates files with mode 0600 on Unix, which
    /// `parse_dotenv` requires.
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
}

#[cfg(test)]
mod bash_pass_redaction_tests {
    use std::collections::BTreeSet;

    use super::*;

    fn agent(pass: &[&str]) -> serde_json::Value {
        serde_json::json!({
            "model": "m", "provider": "ollama",
            "policy": {
                "max_iterations": 1, "max_total_tokens": 1, "max_tool_calls": 0,
                "max_subagent_depth": 0, "allow_mutations": false,
                "allow_network": false, "on_parse_error": "fail",
                "bash_env": { "pass": pass }
            }
        })
    }

    /// Two agents so the result must merge every agent's `pass` list.
    fn spec_passing(first: &[&str], second: &[&str]) -> PipelineSpec {
        let value = serde_json::json!({
            "budget": { "max_agent_calls": 1, "timeout_secs": 60 },
            "agents": { "a": agent(first), "b": agent(second) }
        });
        PipelineSpec::from_plan_value(value, &[]).expect("spec is valid")
    }

    fn host_env(name: &str) -> Option<String> {
        match name {
            "GITHUB_TOKEN" => Some("ghp_abc123".to_string()),
            "SHORT_TOKEN" => Some("x".to_string()),
            "MY_VAR" => Some("a1b2c3d4e5f6g7h8i9".to_string()),
            "DEBUG" => Some("1".to_string()),
            "WORK_DIR" => Some("/home/user/project".to_string()),
            "NOT_PASSED_TOKEN" => Some("ghp_never_passed_99".to_string()),
            _ => None,
        }
    }

    #[test]
    fn a_passed_credential_named_variable_joins_the_redaction_set() {
        let spec = spec_passing(&["GITHUB_TOKEN"], &[]);

        let values = bash_pass_values(&spec, host_env);

        assert_eq!(
            values.get("GITHUB_TOKEN").map(String::as_str),
            Some("ghp_abc123")
        );
    }

    #[test]
    fn a_credential_name_is_redacted_whatever_its_value_looks_like() {
        let spec = spec_passing(&["SHORT_TOKEN"], &[]);

        let values = bash_pass_values(&spec, host_env);

        assert_eq!(values.get("SHORT_TOKEN").map(String::as_str), Some("x"));
    }

    #[test]
    fn an_opaque_value_under_an_ordinary_name_joins_the_redaction_set() {
        let spec = spec_passing(&[], &["MY_VAR"]);

        let values = bash_pass_values(&spec, host_env);

        assert_eq!(
            values.get("MY_VAR").map(String::as_str),
            Some("a1b2c3d4e5f6g7h8i9")
        );
    }

    #[test]
    fn ordinary_values_under_ordinary_names_are_not_redacted() {
        let spec = spec_passing(&["DEBUG"], &["WORK_DIR"]);

        let values = bash_pass_values(&spec, host_env);

        assert!(values.is_empty(), "{values:?}");
    }

    #[test]
    fn an_unset_passed_name_adds_nothing() {
        let spec = spec_passing(&["UNSET_TOKEN"], &[]);

        let values = bash_pass_values(&spec, host_env);

        assert!(values.is_empty(), "{values:?}");
    }

    #[test]
    fn only_names_listed_in_pass_are_read() {
        let spec = spec_passing(&["GITHUB_TOKEN"], &["MY_VAR", "DEBUG"]);
        let queried = std::cell::RefCell::new(BTreeSet::new());

        let values = bash_pass_values(&spec, |name| {
            queried.borrow_mut().insert(name.to_string());
            host_env(name)
        });

        assert_eq!(
            queried.into_inner(),
            BTreeSet::from(["DEBUG", "GITHUB_TOKEN", "MY_VAR"].map(String::from))
        );
        assert_eq!(
            values.keys().map(String::as_str).collect::<Vec<_>>(),
            ["GITHUB_TOKEN", "MY_VAR"]
        );
    }

    #[test]
    fn redaction_values_include_passed_credentials_and_declared_secrets() {
        let spec = spec_passing(&["GITHUB_TOKEN"], &[]);
        let declared = BTreeMap::from([("OWN".to_string(), "own-secret-value".to_string())]);

        let values = redaction_values_with(&spec, &declared, host_env);

        assert_eq!(
            values.get("GITHUB_TOKEN").map(String::as_str),
            Some("ghp_abc123")
        );
        assert_eq!(
            values.get("OWN").map(String::as_str),
            Some("own-secret-value")
        );
        let redacted = orno_core::events::Redactor::new(&values)
            .redact("bash printed ghp_abc123 and own-secret-value");
        assert!(!redacted.contains("ghp_abc123"), "{redacted}");
        assert!(!redacted.contains("own-secret-value"), "{redacted}");
    }
}
