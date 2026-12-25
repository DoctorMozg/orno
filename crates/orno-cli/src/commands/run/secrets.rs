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
use orno_core::pipeline::PipelineSpec;

use super::RunFlags;

pub(crate) fn host_env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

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
pub(crate) fn provider_key_values<'a>(
    secrets: &BTreeMap<String, String>,
    providers: impl Iterator<Item = &'a str>,
    lookup: impl Fn(&str) -> Option<String>,
) -> BTreeMap<String, String> {
    let mut out = secrets.clone();
    for env_name in providers.filter_map(orno_core::llm::provider_api_key_env) {
        if let Some(value) = lookup(env_name) {
            let name = if out.get(env_name).is_some_and(|existing| existing != &value) {
                format!("provider_env:{env_name}")
            } else {
                env_name.to_owned()
            };
            out.entry(name).or_insert(value);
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
    let inferred = provider_key_values(known, providers, host_env);
    serde_json::from_value::<PipelineSpec>(plan.clone()).map_or_else(
        |_| {
            let mut literals: BTreeSet<_> = inferred.values().map(String::as_str).collect();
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
        |spec| {
            Redactor::for_pipeline(&spec, known, host_env)
                .combined_with(&spec.inspection_redactor(known, declared))
        },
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

/// Scrub the full displayed chain while preserving the signal-based exit code
/// and typed SDK pre-start refusals.
pub(crate) fn redacted_error(redactor: &Redactor, error: anyhow::Error) -> anyhow::Error {
    if error.is::<crate::commands::Interrupted>() {
        return error;
    }
    if let Some(refusal) = error.downcast_ref::<super::js::SdkRefusal>() {
        let rendered = redactor.redact(&format!("{error:#}")).into_owned();
        let message = if rendered.trim().is_empty() {
            "***".to_owned()
        } else {
            rendered
        };
        return anyhow::Error::new(super::js::SdkRefusal {
            kind: refusal.kind,
            message,
        });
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
mod parse_dotenv_tests;

#[cfg(test)]
mod provider_key_tests;

#[cfg(test)]
mod header_redaction_tests;

#[cfg(test)]
mod resolve_declared_tests;

#[cfg(test)]
mod bash_pass_redaction_tests;
