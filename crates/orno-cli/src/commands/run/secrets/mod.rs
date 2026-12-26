//! Env and secrets resolution, inline `-e KEY=VAL` handling, and redactor helpers.

mod dotenv;

use std::collections::{BTreeMap, BTreeSet, HashSet};

use anyhow::{Result, anyhow, bail};
use serde_json::Value;

use orno_core::events::Redactor;
use orno_core::pipeline::PipelineSpec;

use super::flags::RunFlags;
use super::shared::SdkRefusal;
use dotenv::{DotenvSource, read_dotenv};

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

/// Resolve `env` and `secrets` per the documented precedence order using process env.
pub(crate) fn resolve_declared(
    env_names: &[String],
    secret_names: &[String],
    flags: &RunFlags,
) -> Result<ResolvedInputs> {
    resolve_declared_with(env_names, secret_names, flags, host_env)
}

/// Resolve `env` and `secrets` using `lookup` as the base environment.
///
/// - `env`: `lookup` for `env_names` < `--env-file` (later files shadow earlier) < `-e KEY=VAL`.
/// - `secrets`: `lookup` for `secret_names` < private env files < `--secrets-file`.
pub(crate) fn resolve_declared_with(
    env_names: &[String],
    secret_names: &[String],
    flags: &RunFlags,
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<ResolvedInputs> {
    let declared_secrets: HashSet<&str> = secret_names.iter().map(String::as_str).collect();
    let declared_env: HashSet<&str> = env_names.iter().map(String::as_str).collect();

    let mut env: BTreeMap<String, String> = BTreeMap::new();
    let mut secrets: BTreeMap<String, String> = BTreeMap::new();

    for name in env_names {
        if let Some(val) = lookup(name) {
            env.insert(name.clone(), val);
        }
    }

    for name in secret_names {
        if let Some(val) = lookup(name) {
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
    if let Some(refusal) = error.downcast_ref::<SdkRefusal>() {
        let rendered = redactor.redact(&format!("{error:#}")).into_owned();
        return anyhow::Error::new(SdkRefusal::new(refusal.kind, rendered));
    }
    anyhow::Error::msg(redactor.redact(&format!("{error:#}")).into_owned())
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
