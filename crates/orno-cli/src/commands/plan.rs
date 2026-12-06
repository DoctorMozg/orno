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
    let mut inspection = SchemaMask {
        redactor,
        aliases: &aliases,
        original: &original,
        resources: BTreeMap::new(),
    };
    inspection.classify();
    inspection.mask(schema, "");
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

struct SchemaMask<'a> {
    redactor: &'a Redactor,
    aliases: &'a BTreeMap<String, String>,
    original: &'a Value,
    // A schema path maps to the root of its resource, in the authored document.
    resources: BTreeMap<String, String>,
}

impl SchemaMask<'_> {
    fn classify(&mut self) {
        let mut children = vec![String::new()];
        let mut targets = Vec::new();
        // Visit standard positions before following references into extensions.
        while let Some(path) = children.pop().or_else(|| targets.pop()) {
            if self.resources.contains_key(&path) {
                continue;
            }
            let Some(node) = self.original.pointer(&path).and_then(Value::as_object) else {
                continue;
            };
            let base = if node.get("$id").is_some_and(Value::is_string) {
                path.clone()
            } else {
                self.resource_at(&path).to_owned()
            };
            self.resources.insert(path.clone(), base);

            for (key, child) in node {
                let child_path = pointer_child(&path, key);
                if schema_name_map(key) && key != "dependentRequired" {
                    if let Some(map) = child.as_object() {
                        children.extend(map.keys().map(|name| pointer_child(&child_path, name)));
                    }
                } else if schema_child(key) {
                    if let Some(items) = child.as_array() {
                        if matches!(
                            key.as_str(),
                            "allOf" | "anyOf" | "oneOf" | "prefixItems" | "items"
                        ) {
                            children.extend(
                                (0..items.len())
                                    .map(|index| pointer_child(&child_path, &index.to_string())),
                            );
                        }
                    } else {
                        children.push(child_path);
                    }
                } else if REFERENCE_KEYWORDS.contains(&key.as_str())
                    && let Some((resource, fragment)) = child.as_str().and_then(split_reference)
                    && let Some(base) = self.local_base(&path, resource)
                    && fragment.starts_with('/')
                    && valid_pointer(&fragment)
                {
                    targets.push(format!("{base}{fragment}"));
                }
            }
        }
    }

    fn resource_at(&self, mut path: &str) -> &str {
        loop {
            if let Some(base) = self.resources.get(path) {
                return base;
            }
            let Some((parent, _)) = path.rsplit_once('/') else {
                return "";
            };
            path = parent;
        }
    }

    fn local_base(&self, path: &str, resource: &str) -> Option<&str> {
        let base = self.resource_at(path);
        let id = self
            .original
            .pointer(base)?
            .get("$id")
            .and_then(Value::as_str);
        if resource.is_empty() || id.is_some_and(|id| same_resource(id, resource)) {
            Some(base)
        } else {
            // An absolute self-reference can also leave an embedded resource.
            self.original["$id"]
                .as_str()
                .filter(|id| *id == resource && resource.contains(':'))?;
            Some("")
        }
    }

    fn fixed_key(&self, path: &str, key: &str) -> bool {
        self.resources.contains_key(path) && standard_schema_keyword(key)
    }

    fn mask(&self, value: &mut Value, path: &str) {
        match value {
            Value::Object(map) => {
                for (key, child) in map.iter_mut() {
                    if self.fixed_key(path, key) {
                        if matches!(key.as_str(), "type" | "$schema") {
                            continue;
                        }
                        if REFERENCE_KEYWORDS.contains(&key.as_str())
                            && let Value::String(reference) = child
                        {
                            self.mask_reference(reference, path);
                            continue;
                        }
                    }
                    self.mask(child, &pointer_child(path, key));
                }
                rename_keys(map, self.aliases, |key| !self.fixed_key(path, key));
            },
            Value::Array(items) => {
                for (index, item) in items.iter_mut().enumerate() {
                    self.mask(item, &pointer_child(path, &index.to_string()));
                }
            },
            // Exact enum/const names share aliases with property declarations.
            Value::String(_) => mask_name(self.redactor, self.aliases, value),
            _ => {},
        }
    }

    fn mask_reference(&self, reference: &mut String, path: &str) {
        if let Some((resource, fragment)) = split_reference(reference)
            && let Some(base) = self.local_base(path, resource)
        {
            let masked = if fragment.starts_with('/') {
                self.mask_pointer(base, &fragment)
            } else {
                self.aliases.get(&fragment).cloned()
            };
            if let Some(masked) = masked.filter(|masked| *masked != fragment) {
                *reference = format!("{resource}{}", encode_pointer_fragment(&masked));
            }
        }
        // An alias can still leave a credential spanning multiple pointer tokens.
        // Rewriting those tokens independently could point at a different schema.
        let contains_secret = |text: &str| matches!(self.redactor.redact(text), Cow::Owned(_));
        if contains_secret(reference)
            || decode_fragment(reference)
                .as_deref()
                .is_some_and(contains_secret)
            || split_reference(reference).is_some_and(|(_, fragment)| contains_secret(&fragment))
        {
            *reference = "***".into();
        }
    }

    fn mask_pointer(&self, base: &str, pointer: &str) -> Option<String> {
        if !valid_pointer(pointer) {
            return None;
        }
        let mut path = base.to_owned();
        let mut parent = self.original.pointer(base)?;
        let mut rendered = String::new();
        for token in pointer.strip_prefix('/')?.split('/') {
            let key = token.replace("~1", "/").replace("~0", "~");
            let display_key = if parent.is_object() && !self.fixed_key(&path, &key) {
                self.aliases.get(&key).unwrap_or(&key)
            } else {
                &key
            };
            parent = if parent.is_array() {
                parent.pointer(&format!("/{token}"))?
            } else {
                parent.get(&key)?
            };
            push_pointer_token(&mut rendered, display_key);
            push_pointer_token(&mut path, &key);
        }
        Some(rendered)
    }
}

fn pointer_child(parent: &str, key: &str) -> String {
    let mut path = parent.to_owned();
    push_pointer_token(&mut path, key);
    path
}

fn push_pointer_token(path: &mut String, key: &str) {
    path.push('/');
    path.push_str(&key.replace('~', "~0").replace('/', "~1"));
}

fn valid_pointer(pointer: &str) -> bool {
    pointer
        .split('~')
        .skip(1)
        .all(|part| part.starts_with(['0', '1']))
}

fn split_reference(reference: &str) -> Option<(&str, String)> {
    let (resource, fragment) = reference.split_once('#')?;
    Some((resource, decode_fragment(fragment)?))
}

fn same_resource(id: &str, resource: &str) -> bool {
    let id = id.split('#').next().unwrap_or_default();
    if resource == id {
        return true;
    }

    let (id_path, id_query) = split_uri_query(id);
    let (path, query) = split_uri_query(resource);
    if id_query != query {
        return false;
    }
    if path.is_empty() {
        return true;
    }

    let (origin, id_path) = split_uri_origin(id_path);
    if let Some(network_path) = path.strip_prefix("//") {
        let (_, authority) = origin.split_once("://").unwrap_or_default();
        let end = network_path.find('/').unwrap_or(network_path.len());
        let (host, path) = network_path.split_at(end);
        return !authority.is_empty()
            && host == authority
            && normalized_uri_path(if path.is_empty() { "/" } else { path })
                == normalized_uri_path(id_path);
    }
    let (reference_origin, path) = split_uri_origin(path);
    if !reference_origin.is_empty() && reference_origin != origin {
        return false;
    }
    if !reference_origin.is_empty() || path.starts_with('/') {
        return normalized_uri_path(path) == normalized_uri_path(id_path);
    }
    if path
        .split('/')
        .next()
        .is_some_and(|first| first.contains(':'))
    {
        return false;
    }
    let directory = id_path.rsplit_once('/').map_or("", |(dir, _)| dir);
    let merged = if directory.is_empty() && !id_path.starts_with('/') && origin.is_empty() {
        path.to_owned()
    } else {
        format!("{directory}/{path}")
    };
    normalized_uri_path(&merged) == normalized_uri_path(id_path)
}

fn split_uri_query(uri: &str) -> (&str, Option<&str>) {
    uri.split_once('?')
        .map_or((uri, None), |(path, query)| (path, Some(query)))
}

fn split_uri_origin(uri: &str) -> (&str, &str) {
    let Some((scheme, remainder)) = uri.split_once("://") else {
        return ("", uri);
    };
    if !scheme.starts_with(|ch: char| ch.is_ascii_alphabetic())
        || !scheme
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"+-.".contains(&byte))
    {
        return ("", uri);
    }
    let end = remainder.find('/').unwrap_or(remainder.len());
    let (origin, path) = uri.split_at(scheme.len() + 3 + end);
    (origin, if path.is_empty() { "/" } else { path })
}

fn normalized_uri_path(path: &str) -> Vec<&str> {
    let mut segments = Vec::new();
    let absolute = path.starts_with('/');
    let tail = path.rsplit('/').next();
    for segment in path.split('/') {
        match segment {
            "." => {},
            ".." if segments.len() > usize::from(absolute) && segments.last() != Some(&"..") => {
                segments.pop();
            },
            ".." if absolute => {},
            _ => segments.push(segment),
        }
    }
    if matches!(tail, Some("." | "..")) {
        segments.push("");
    }
    segments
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
