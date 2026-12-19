//! Env and secrets resolution: dotenv parsing, inline `-e KEY=VAL`
//! handling, and `resolve_declared`, which builds the two disjoint value
//! maps a script run receives.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::File;
use std::io::Read;
use std::path::Path;

use anyhow::{Context, Result, anyhow, bail};
use serde_json::Value;

use orno_core::events::Redactor;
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
///   private env files < `--secrets-file` (later files shadow earlier).
///
/// Classification is by name. A binding whose key is declared in
/// `secret_names` always lands in `secrets`. Only private files may supply
/// secrets on Unix. A secret on `-e` is refused because `argv` leaks into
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
        for (k, v) in read_dotenv(file, DotenvSource::Env(&declared_secrets))? {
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
        for (k, v) in read_dotenv(file, DotenvSource::Secrets)? {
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
        tracing::warn!(key = %k, "empty value for `-e`");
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

/// Establish a redactor before validating any potentially secret-bearing plan fields.
pub(crate) fn preliminary_redactor(
    plan: &Value,
    known: &BTreeMap<String, String>,
    declared: &[String],
) -> Redactor {
    let providers = plan["agents"].as_object().into_iter().flat_map(|agents| {
        agents
            .values()
            .filter_map(|agent| agent["provider"].as_str())
    });
    let known = provider_key_values(known, providers, |name| std::env::var(name).ok());
    serde_json::from_value::<PipelineSpec>(plan.clone()).map_or_else(
        |_| {
            let mut literals: BTreeSet<_> = known.values().map(String::as_str).collect();
            for section in ["agents", "commands", "mcp_servers"] {
                for item in plan[section]
                    .as_object()
                    .into_iter()
                    .flat_map(serde_json::Map::values)
                {
                    let credential_sites = [
                        item.get("headers"),
                        item.get("env"),
                        item.pointer("/policy/bash_env/set"),
                        item.get("auth"),
                    ];
                    for value in credential_sites.into_iter().flatten() {
                        collect_raw_credentials(value, &mut literals);
                    }
                }
            }
            Redactor::new(
                &literals
                    .into_iter()
                    .enumerate()
                    .map(|(i, text)| (i.to_string(), text.to_owned()))
                    .collect(),
            )
        },
        |spec| spec.inspection_redactor(&known, declared),
    )
}

// Malformed credential fields can contain nested strings that serde would reject.
fn collect_raw_credentials<'a>(value: &'a Value, values: &mut BTreeSet<&'a str>) {
    match value {
        Value::String(text) => {
            values.insert(text);
        },
        Value::Array(items) => {
            for item in items {
                collect_raw_credentials(item, values);
            }
        },
        Value::Object(fields) => {
            for value in fields.values() {
                collect_raw_credentials(value, values);
            }
        },
        _ => {},
    }
}

/// Scrub the full displayed chain while preserving the signal-based exit code.
pub(crate) fn redacted_error(redactor: &Redactor, error: anyhow::Error) -> anyhow::Error {
    if error.is::<crate::commands::Interrupted>() {
        return error;
    }
    anyhow::Error::msg(redactor.redact(&format!("{error:#}")).into_owned())
}

const MAX_DOTENV_BYTES: usize = 1024 * 1024;

#[derive(Clone, Copy)]
enum DotenvSource<'a> {
    Env(&'a HashSet<&'a str>),
    Secrets,
}

fn read_dotenv(path: &Path, source: DotenvSource<'_>) -> Result<Vec<(String, String)>> {
    let file =
        File::open(path).with_context(|| format!("opening env file `{}`", path.display()))?;

    // Check the opened object so the permission check covers the bytes we read.
    #[cfg(unix)]
    let public_mode = {
        use std::os::unix::fs::PermissionsExt;
        let mode = file
            .metadata()
            .with_context(|| format!("checking permissions of env file `{}`", path.display()))?
            .permissions()
            .mode()
            & 0o777;
        (mode & 0o077 != 0).then_some(mode)
    };
    #[cfg(not(unix))]
    let public_mode = None::<u32>;

    if let (DotenvSource::Secrets, Some(mode)) = (source, public_mode) {
        bail!(
            "`--secrets-file` `{}` has permissions {mode:#05o} — secrets files must be 0600",
            path.display(),
        );
    }

    let mut bytes = Vec::new();
    file.take(MAX_DOTENV_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .with_context(|| format!("reading env file `{}`", path.display()))?;
    if bytes.len() > MAX_DOTENV_BYTES {
        bail!(
            "env file `{}` exceeds the {MAX_DOTENV_BYTES}-byte limit",
            path.display(),
        );
    }
    let contents = std::str::from_utf8(&bytes)
        .with_context(|| format!("env file `{}` is not valid UTF-8", path.display()))?;
    let bindings = parse_dotenv(path, contents)?;
    if let (DotenvSource::Env(secret_names), Some(mode)) = (source, public_mode)
        && let Some((key, _)) = bindings
            .iter()
            .find(|(key, _)| secret_names.contains(key.as_str()))
    {
        bail!(
            "`--env-file` `{}` has permissions {mode:#05o} and contains declared secret `{key}`; \
             use a private file with permissions 0600",
            path.display()
        );
    }
    Ok(bindings)
}

fn parse_dotenv(path: &Path, contents: &str) -> Result<Vec<(String, String)>> {
    // Some editors prepend a UTF-8 BOM that would become part of the first key.
    let stripped = contents.strip_prefix('\u{FEFF}').unwrap_or(contents);
    let mut lines = stripped.split_inclusive('\n').enumerate();

    let mut out = Vec::new();
    while let Some((lineno, raw)) = lines.next() {
        let line = raw.trim_start();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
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
        let value = parse_dotenv_value(raw_value, &mut lines).with_context(|| {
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

fn parse_dotenv_value<'a>(
    raw: &'a str,
    lines: &mut impl Iterator<Item = (usize, &'a str)>,
) -> Result<String> {
    let trimmed = raw.trim_start();
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return Ok(String::new());
    }

    if let Some(quote @ ('"' | '\'')) = trimmed.chars().next() {
        return parse_dotenv_quoted(quote, &trimmed[1..], lines);
    }

    // Preserve hashes inside unquoted values unless separated by whitespace.
    let cut = trimmed
        .find(" #")
        .or_else(|| trimmed.find("\t#"))
        .unwrap_or(trimmed.len());
    Ok(trimmed[..cut].trim_end().to_string())
}

fn parse_dotenv_quoted<'a>(
    quote: char,
    rest: &'a str,
    lines: &mut impl Iterator<Item = (usize, &'a str)>,
) -> Result<String> {
    let quote_name = if quote == '"' { "double" } else { "single" };
    let mut value = String::new();
    for line in std::iter::once(rest).chain(lines.map(|(_, line)| line)) {
        if let Some((part, tail)) = line.split_once(quote) {
            let tail = tail.trim_start();
            if !tail.is_empty() && !tail.starts_with('#') {
                bail!("trailing content after closing {quote_name}-quote");
            }
            value.push_str(part);
            return Ok(if quote == '"' {
                value.replace("\\n", "\n")
            } else {
                value
            });
        }
        if quote == '"'
            && let Some(part) = line.strip_suffix("\r\n")
        {
            value.push_str(part);
            value.push('\n');
        } else {
            value.push_str(line);
        }
    }
    bail!("unterminated {quote_name}-quoted value")
}

#[cfg(test)]
mod parse_dotenv_tests {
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

    fn spec_with_headers(headers: &[(&str, Value)]) -> PipelineSpec {
        let headers: serde_json::Map<String, Value> = headers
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
                    "allow_network": false, "max_parse_retries": 0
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
        let redactor = Redactor::new(&redaction_values(&spec, &BTreeMap::new()));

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
}

#[cfg(test)]
mod bash_pass_redaction_tests {
    use std::collections::BTreeSet;

    use super::*;

    fn agent(pass: &[&str]) -> Value {
        serde_json::json!({
            "model": "m", "provider": "ollama",
            "policy": {
                "max_iterations": 1, "max_total_tokens": 1, "max_tool_calls": 0,
                "max_subagent_depth": 0, "allow_mutations": false,
                "allow_network": false, "max_parse_retries": 0,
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
        let redacted =
            Redactor::new(&values).redact("bash printed ghp_abc123 and own-secret-value");
        assert!(!redacted.contains("ghp_abc123"), "{redacted}");
        assert!(!redacted.contains("own-secret-value"), "{redacted}");
    }
}
