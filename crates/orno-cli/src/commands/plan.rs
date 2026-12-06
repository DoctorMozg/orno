use std::path::Path;

use anyhow::{Context, Result};
use orno_core::events::Redactor;
use serde_json::Value;

use super::run::RunFlags;
use super::run::secrets::redaction_values;
use super::script;

/// Prints the validated spec as pretty JSON; the maps are ordered, so two
/// runs of one pipeline print the same bytes.
pub fn run(path: &Path, flags: &RunFlags) -> Result<()> {
    let loaded = script::load_script(path, flags)?;
    let mut value = loaded
        .spec
        .to_plan_display_value()
        .context("serializing the spec")?;
    let redactor = Redactor::new(&redaction_values(&loaded.spec, &loaded.secrets));
    mask_plan_values(&redactor, &loaded.vm.declared().secrets, &mut value);
    value.sort_all_objects();
    let pretty = serde_json::to_string_pretty(&value).context("serializing the spec")?;
    println!("{pretty}");
    Ok(())
}

fn mask_plan_values(redactor: &Redactor, declared_secrets: &[String], plan: &mut Value) {
    // Scrub free-form data and credential slots without changing plan keys,
    // declared identifiers, or protocol values such as policy enums and stages.
    if let Some(agents) = plan["agents"].as_object_mut() {
        for agent in agents.values_mut() {
            mask_fields(
                redactor,
                agent,
                &["system", "base_url", "headers", "output_schema"],
            );
            mask_fields(
                redactor,
                &mut agent["policy"],
                &["allowed_domains", "blocked_domains", "roots", "sandbox"],
            );
        }
    }
    if let Some(servers) = plan["mcp_servers"].as_object_mut() {
        for server in servers.values_mut() {
            mask_fields(redactor, server, &["command", "env", "url", "headers"]);
            if let Some(auth) = server.get_mut("auth") {
                mask_fields(redactor, auth, &["user", "password", "token"]);
            }
        }
    }
    if let Some(commands) = plan["commands"].as_object_mut() {
        for command in commands.values_mut() {
            mask_fields(redactor, command, &["argv", "sandbox"]);
            if let Some(env) = command["env"].as_object_mut() {
                for (key, value) in env {
                    if value.is_string()
                        && (declared_secrets.contains(key) || credential_env_key(key))
                    {
                        *value = Value::String("***".into());
                    } else {
                        mask_text(redactor, value);
                    }
                }
            }
        }
    }
    if let Some(git) = plan.get_mut("git") {
        mask_fields(redactor, git, &["repo", "merge_into"]);
    }
}

fn credential_env_key(key: &str) -> bool {
    let key = key.to_ascii_uppercase();
    key.split('_').any(|word| {
        matches!(
            word,
            "TOKEN"
                | "PASSWORD"
                | "PASSWD"
                | "SECRET"
                | "CREDENTIAL"
                | "CREDENTIALS"
                | "AUTHORIZATION"
                | "COOKIE"
                | "APIKEY"
        )
    }) || ["API_KEY", "PRIVATE_KEY", "ACCESS_KEY"]
        .iter()
        .any(|suffix| key.ends_with(suffix))
}

fn mask_fields(redactor: &Redactor, value: &mut Value, fields: &[&str]) {
    for field in fields {
        if let Some(value) = value.get_mut(field) {
            mask_text(redactor, value);
        }
    }
}

fn mask_text(redactor: &Redactor, value: &mut Value) {
    match value {
        Value::String(text) => {
            if let std::borrow::Cow::Owned(masked) = redactor.redact(text) {
                *text = masked;
            }
        },
        Value::Array(items) => items.iter_mut().for_each(|item| mask_text(redactor, item)),
        Value::Object(map) => {
            for (key, value) in map {
                if key != "$secret" {
                    mask_text(redactor, value);
                }
            }
        },
        _ => {},
    }
}
