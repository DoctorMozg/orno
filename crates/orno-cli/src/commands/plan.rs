use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{Context, Result};
use orno_core::events::Redactor;
use orno_core::pipeline::{McpServerConfig, PipelineSpec};
use serde_json::{Map, Value};

use super::run::RunFlags;
use super::run::secrets::provider_key_values;
use super::script;

/// Prints the validated plan inspection as sorted, pretty JSON.
pub fn run(path: &Path, flags: &RunFlags) -> Result<()> {
    let loaded = script::load_script(path, flags)?;
    let mut value = loaded
        .spec
        .to_plan_display_value()
        .context("serializing the spec")?;
    let configured = value.get("middleware").is_some();
    let declared = &loaded.vm.declared().secrets;
    let redactor = inspection_redactor(&loaded.spec, &loaded.secrets, declared, configured);
    mask_plan_values(&redactor, declared, &mut value, configured);
    value.sort_all_objects();
    let pretty = serde_json::to_string_pretty(&value).context("serializing the spec")?;
    println!("{pretty}");
    Ok(())
}

fn inspection_redactor(
    spec: &PipelineSpec,
    secrets: &BTreeMap<String, String>,
    declared: &[String],
    configured: bool,
) -> Redactor {
    // Ambient provider values participate only in configured inspection.
    let providers = if configured {
        provider_key_values(
            &BTreeMap::new(),
            spec.agents.values().map(|agent| agent.provider.as_str()),
            |name| std::env::var(name).ok(),
        )
    } else {
        BTreeMap::new()
    };
    let stdio_env = spec.mcp_servers.values().filter_map(|server| match server {
        McpServerConfig::Stdio(server) => Some(&server.env),
        _ => None,
    });
    let env_literals = spec
        .commands
        .values()
        .map(|command| &command.env)
        .chain(stdio_env)
        .flatten()
        .filter(|(key, _)| credential_env_key(key, declared))
        .filter_map(|(_, value)| value.literal());
    // Number the entries so equally named slots in different scopes all contribute.
    let patterns = secrets
        .values()
        .chain(providers.values())
        .map(String::as_str)
        .chain(spec.inspection_literal_credentials())
        .chain(env_literals)
        .enumerate()
        .map(|(index, value)| (index.to_string(), value.to_owned()))
        .collect();
    Redactor::new(&patterns)
}

fn tool_selector_aliases(redactor: &Redactor, plan: &Value) -> BTreeMap<String, String> {
    let tool_names = plan["agents"]
        .as_object()
        .into_iter()
        .flat_map(Map::values)
        .flat_map(|agent| {
            [
                agent.get("allowed_tools"),
                agent.pointer("/middleware/context_budget/tools"),
            ]
        })
        .chain([plan.pointer("/middleware/defaults/context_budget/tools")])
        .flatten()
        .filter_map(Value::as_array)
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    key_aliases(redactor, tool_names)
}

fn mask_plan_values(redactor: &Redactor, declared: &[String], plan: &mut Value, configured: bool) {
    let tool_aliases = tool_selector_aliases(redactor, plan);
    // Declaration IDs and protocol values have their own roles in the inspection.
    if let Some(agents) = plan["agents"].as_object_mut() {
        for agent in agents.values_mut() {
            mask_fields(redactor, agent, &["system", "base_url", "model"]);
            mask_fields(
                redactor,
                &mut agent["policy"],
                &["allowed_domains", "blocked_domains", "roots", "sandbox"],
            );
            mask_credentials(redactor, agent, "headers", configured, |_| false);
            if let Some(schema) = agent.get_mut("output_schema") {
                mask_output_schema(redactor, schema);
            }
            for pointer in ["/allowed_tools", "/middleware/context_budget/tools"] {
                if let Some(tools) = agent.pointer_mut(pointer) {
                    mask_names(redactor, &tool_aliases, tools);
                }
            }
        }
    }
    if let Some(servers) = plan["mcp_servers"].as_object_mut() {
        for server in servers.values_mut() {
            mask_fields(redactor, server, &["command", "url"]);
            mask_credentials(redactor, server, "headers", configured, |_| false);
            mask_credentials(redactor, server, "env", configured, |key| {
                credential_env_key(key, declared)
            });
            if let Some(auth) = server.get_mut("auth") {
                mask_fields(redactor, auth, &["user"]);
                for field in ["password", "token"] {
                    if let Some(value) = auth.get_mut(field) {
                        mask_credential_value(redactor, value, false);
                    }
                }
            }
        }
    }
    if let Some(commands) = plan["commands"].as_object_mut() {
        for command in commands.values_mut() {
            mask_fields(redactor, command, &["argv", "sandbox"]);
            mask_credentials(redactor, command, "env", configured, |key| {
                credential_env_key(key, declared)
            });
        }
    }
    if let Some(git) = plan.get_mut("git") {
        mask_fields(redactor, git, &["repo", "merge_into"]);
    }
    if let Some(tools) = plan.pointer_mut("/middleware/defaults/context_budget/tools") {
        mask_names(redactor, &tool_aliases, tools);
    }
}

fn credential_env_key(key: &str, declared: &[String]) -> bool {
    let upper = key.to_ascii_uppercase();
    declared.iter().any(|name| name == key)
        || upper == "AUTH"
        || [
            "TOKEN",
            "PASSWORD",
            "PASSWD",
            "SECRET",
            "CREDENTIAL",
            "CREDENTIALS",
            "AUTHORIZATION",
            "COOKIE",
            "APIKEY",
            "API_KEY",
            "PRIVATE_KEY",
            "ACCESS_KEY",
        ]
        .iter()
        .any(|&name| {
            upper == name
                || upper
                    .strip_suffix(name)
                    .is_some_and(|prefix| prefix.ends_with('_'))
        })
}

fn mask_credentials(
    redactor: &Redactor,
    section: &mut Value,
    field: &str,
    mask_keys: bool,
    is_credential: impl Fn(&str) -> bool,
) {
    let Some(map) = section.get_mut(field).and_then(Value::as_object_mut) else {
        return;
    };
    for (key, value) in map.iter_mut() {
        mask_credential_value(redactor, value, is_credential(key));
    }
    if mask_keys {
        let aliases = key_aliases(redactor, map.keys().map(String::as_str).collect());
        rename_keys(map, &aliases, |_| true);
    }
}

fn mask_credential_value(redactor: &Redactor, value: &mut Value, explicit: bool) {
    if value.is_object() {
        // The name is part of the handle. Its prefix is free-form text.
        mask_fields(redactor, value, &["prefix"]);
    } else if explicit {
        *value = Value::String("***".into());
    } else if value.as_str() != Some("***") {
        mask_text(redactor, value);
    }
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
            if let Cow::Owned(masked) = redactor.redact(text) {
                *text = masked;
            }
        },
        Value::Array(items) => items.iter_mut().for_each(|item| mask_text(redactor, item)),
        Value::Object(map) => map
            .values_mut()
            .for_each(|value| mask_text(redactor, value)),
        _ => {},
    }
}

fn key_aliases(redactor: &Redactor, names: BTreeSet<&str>) -> BTreeMap<String, String> {
    // Reserve original names before assigning aliases, including literal marker keys.
    let mut reserved: BTreeSet<_> = names.iter().map(|name| (*name).to_owned()).collect();
    let mut aliases = BTreeMap::new();
    for name in names {
        if let Cow::Owned(masked) = redactor.redact(name) {
            let mut alias = masked.clone();
            for suffix in 2.. {
                if reserved.insert(alias.clone()) {
                    break;
                }
                alias = format!("{masked}#{suffix}");
            }
            aliases.insert(name.to_owned(), alias);
        }
    }
    aliases
}

fn rename_keys(
    map: &mut Map<String, Value>,
    aliases: &BTreeMap<String, String>,
    rename: impl Fn(&str) -> bool,
) {
    let renames: Vec<_> = map
        .keys()
        .filter(|name| rename(name))
        .filter_map(|name| aliases.get_key_value(name))
        .collect();
    for (name, alias) in renames {
        if let Some(value) = map.remove(name) {
            map.insert(alias.clone(), value);
        }
    }
}

fn mask_output_schema(redactor: &Redactor, schema: &mut Value) {
    if redactor.is_noop() {
        return;
    }
    // A name can be declared in one subschema and referenced in another.
    let mut names = BTreeSet::new();
    collect_schema_names(schema, &mut names);
    let aliases = key_aliases(redactor, names);
    // Inspect pointer paths against the original, before any keys are renamed.
    let original = schema.clone();
    mask_schema_node(redactor, &aliases, schema, &original);
}

fn collect_schema_names<'a>(value: &'a Value, names: &mut BTreeSet<&'a str>) {
    match value {
        Value::Object(map) => {
            names.extend(map.keys().map(String::as_str));
            map.values()
                .for_each(|value| collect_schema_names(value, names));
        },
        Value::Array(items) => {
            for item in items {
                collect_schema_names(item, names);
            }
        },
        Value::String(name) => {
            names.insert(name);
        },
        _ => {},
    }
}

fn schema_name_map(keyword: &str) -> bool {
    matches!(
        keyword,
        "properties"
            | "patternProperties"
            | "$defs"
            | "definitions"
            | "dependentSchemas"
            | "dependentRequired"
            | "dependencies"
    )
}

fn schema_child(keyword: &str) -> bool {
    matches!(
        keyword,
        "allOf"
            | "anyOf"
            | "oneOf"
            | "not"
            | "if"
            | "then"
            | "else"
            | "items"
            | "additionalItems"
            | "prefixItems"
            | "contains"
            | "propertyNames"
            | "additionalProperties"
            | "unevaluatedProperties"
            | "unevaluatedItems"
            | "contentSchema"
    )
}

const REFERENCE_KEYWORDS: [&str; 3] = ["$ref", "$recursiveRef", "$dynamicRef"];

fn standard_schema_keyword(keyword: &str) -> bool {
    schema_name_map(keyword)
        || schema_child(keyword)
        || REFERENCE_KEYWORDS.contains(&keyword)
        || matches!(
            keyword,
            "$schema"
                | "$id"
                | "id"
                | "$anchor"
                | "$dynamicAnchor"
                | "$recursiveAnchor"
                | "$vocabulary"
                | "$comment"
                | "type"
                | "enum"
                | "const"
                | "multipleOf"
                | "maximum"
                | "minimum"
                | "exclusiveMaximum"
                | "exclusiveMinimum"
                | "maxLength"
                | "minLength"
                | "pattern"
                | "maxItems"
                | "minItems"
                | "uniqueItems"
                | "maxContains"
                | "minContains"
                | "maxProperties"
                | "minProperties"
                | "required"
                | "format"
                | "contentEncoding"
                | "contentMediaType"
                | "title"
                | "description"
                | "default"
                | "deprecated"
                | "readOnly"
                | "writeOnly"
                | "examples"
        )
}

fn mask_schema_node(
    redactor: &Redactor,
    aliases: &BTreeMap<String, String>,
    schema: &mut Value,
    original: &Value,
) {
    match schema {
        Value::Array(schemas) => {
            for schema in schemas {
                mask_schema_node(redactor, aliases, schema, original);
            }
        },
        Value::Object(node) => {
            rename_keys(node, aliases, |keyword| !standard_schema_keyword(keyword));
            for (keyword, value) in node {
                match keyword.as_str() {
                    keyword if REFERENCE_KEYWORDS.contains(&keyword) => {
                        if let Value::String(reference) = value {
                            mask_schema_reference(redactor, aliases, reference, original);
                        }
                    },
                    "required" => mask_names(redactor, aliases, value),
                    "type" | "$schema" => {},
                    keyword if schema_child(keyword) => {
                        mask_schema_node(redactor, aliases, value, original);
                    },
                    keyword if schema_name_map(keyword) => {
                        if let Some(map) = value.as_object_mut() {
                            rename_keys(map, aliases, |_| true);
                            for child in map.values_mut() {
                                if child.is_array() {
                                    mask_names(redactor, aliases, child);
                                } else {
                                    mask_schema_node(redactor, aliases, child, original);
                                }
                            }
                        }
                    },
                    _ => mask_schema_data(redactor, aliases, value, original),
                }
            }
        },
        _ => {},
    }
}

fn is_local_reference(value: &Value) -> bool {
    value.as_str().is_some_and(|text| text.starts_with('#'))
}

fn mask_schema_data(
    redactor: &Redactor,
    aliases: &BTreeMap<String, String>,
    value: &mut Value,
    original: &Value,
) {
    match value {
        Value::Object(map) => {
            // A local pointer can target an extension that contains another reference.
            let references: Vec<_> = REFERENCE_KEYWORDS
                .into_iter()
                .filter(|key| map.get(*key).is_some_and(is_local_reference))
                .collect();
            rename_keys(map, aliases, |key| !references.contains(&key));
            for (key, child) in map {
                if references.contains(&key.as_str())
                    && let Value::String(reference) = child
                {
                    mask_schema_reference(redactor, aliases, reference, original);
                } else {
                    mask_schema_data(redactor, aliases, child, original);
                }
            }
        },
        Value::Array(values) => {
            for value in values {
                mask_schema_data(redactor, aliases, value, original);
            }
        },
        // Reuse the name alias in exact values, including enum/const definitions
        // that a propertyNames constraint reaches through a local reference.
        Value::String(_) => mask_name(redactor, aliases, value),
        _ => {},
    }
}

fn mask_names(redactor: &Redactor, aliases: &BTreeMap<String, String>, value: &mut Value) {
    if let Some(names) = value.as_array_mut() {
        for name in names {
            mask_name(redactor, aliases, name);
        }
    }
}

fn mask_name(redactor: &Redactor, aliases: &BTreeMap<String, String>, value: &mut Value) {
    if let Some(alias) = value.as_str().and_then(|name| aliases.get(name)) {
        *value = Value::String(alias.clone());
    } else {
        mask_text(redactor, value);
    }
}

fn mask_schema_reference(
    redactor: &Redactor,
    aliases: &BTreeMap<String, String>,
    reference: &mut String,
    original: &Value,
) {
    let parsed = reference
        .split_once('#')
        .and_then(|(resource, fragment)| Some((resource, decode_fragment(fragment)?)));
    let Some((resource, fragment)) = parsed else {
        if let Cow::Owned(masked) = redactor.redact(reference) {
            *reference = masked;
        }
        return;
    };
    let masked_resource = redactor.redact(resource);
    let masked = if let Some(pointer) = fragment.strip_prefix('/') {
        mask_pointer(redactor, aliases, pointer, original)
    } else {
        aliases
            .get(&fragment)
            .cloned()
            .unwrap_or_else(|| redactor.redact(&fragment).into_owned())
    };
    if masked != fragment || matches!(masked_resource, Cow::Owned(_)) {
        *reference = format!("{masked_resource}{}", encode_pointer_fragment(&masked));
    }
}

#[derive(Clone, Copy)]
enum SchemaPath {
    Schema,
    NameMap,
    Data,
}

fn mask_pointer(
    redactor: &Redactor,
    aliases: &BTreeMap<String, String>,
    pointer: &str,
    original: &Value,
) -> String {
    let mut rendered = String::new();
    let mut role = SchemaPath::Schema;
    let mut parent = Some(original);
    for token in pointer.split('/') {
        rendered.push('/');
        let key = token.replace("~1", "/").replace("~0", "~");
        if parent.is_some_and(Value::is_array) {
            parent = parent.and_then(|value| value.get(key.parse::<usize>().ok()?));
            rendered.push_str(token);
            continue;
        }
        parent = parent.and_then(|value| value.get(&key));
        let (fixed, next) = match role {
            SchemaPath::Schema if schema_name_map(&key) => (true, SchemaPath::NameMap),
            SchemaPath::Schema if schema_child(&key) => (true, SchemaPath::Schema),
            SchemaPath::Schema => (standard_schema_keyword(&key), SchemaPath::Data),
            SchemaPath::NameMap => (false, SchemaPath::Schema),
            SchemaPath::Data => (
                REFERENCE_KEYWORDS.contains(&key.as_str())
                    && parent.is_some_and(is_local_reference),
                SchemaPath::Data,
            ),
        };
        role = next;
        if fixed {
            rendered.push_str(token);
        } else {
            let alias = aliases.get(&key).map_or_else(
                || redactor.redact(&key),
                |alias| Cow::Borrowed(alias.as_str()),
            );
            rendered.push_str(&alias.replace('~', "~0").replace('/', "~1"));
        }
    }
    rendered
}

fn decode_fragment(fragment: &str) -> Option<String> {
    let mut bytes = fragment.as_bytes().iter().copied();
    let mut decoded = Vec::with_capacity(fragment.len());
    while let Some(byte) = bytes.next() {
        decoded.push(if byte == b'%' {
            let hi = char::from(bytes.next()?).to_digit(16)?;
            let lo = char::from(bytes.next()?).to_digit(16)?;
            u8::try_from(hi * 16 + lo).ok()?
        } else {
            byte
        });
    }
    String::from_utf8(decoded).ok()
}

fn encode_pointer_fragment(pointer: &str) -> String {
    use std::fmt::Write as _;
    let mut fragment = String::from("#");
    for byte in pointer.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=:@/?".contains(&byte) {
            fragment.push(char::from(byte));
        } else {
            write!(fragment, "%{byte:02X}").expect("writing to a String cannot fail");
        }
    }
    fragment
}
