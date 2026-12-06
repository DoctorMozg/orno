use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;

use anyhow::{Context, Result};
use orno_core::events::Redactor;
use orno_core::pipeline::schema::{SchemaDraft, SchemaReferenceRegistry, resolve_schema_resource};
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
        registry: SchemaReferenceRegistry::new(&original),
        resources: BTreeMap::new(),
        resource_uris: BTreeMap::new(),
        anchors: BTreeMap::new(),
        active: HashSet::new(),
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
    registry: Option<SchemaReferenceRegistry<'a>>,
    resources: BTreeMap<String, SchemaSite>,
    resource_uris: BTreeMap<String, String>,
    anchors: BTreeMap<String, BTreeMap<String, SchemaAnchor>>,
    active: HashSet<String>,
}

struct SchemaSite {
    resource_root: String,
    draft: SchemaDraft,
}

struct SchemaAnchor {
    path: String,
    dynamic: bool,
}

#[derive(Clone, Default, Eq, Hash, PartialEq)]
struct SchemaVisit {
    path: String,
    scope: SchemaScope,
}

#[derive(Clone, Default, Eq, Hash, PartialEq)]
struct SchemaScope {
    dynamic_anchors: BTreeMap<String, String>,
    recursive_anchor: Option<String>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum SchemaReferenceKind {
    Static,
    Dynamic,
    Recursive,
}

struct SchemaReference<'a> {
    source: SchemaVisit,
    resource: &'a str,
    fragment: String,
    kind: SchemaReferenceKind,
}

impl SchemaMask<'_> {
    fn discover_resources(&mut self, root: String) {
        let mut pending = vec![root];
        let original = self.original;
        while let Some(path) = pending.pop() {
            if self.resources.contains_key(&path) {
                continue;
            }
            let Some(schema @ Value::Object(node)) = original.pointer(&path) else {
                continue;
            };
            let draft = self.register_schema(&path, schema);
            let subresources = draft
                .subresources_of(schema)
                .map(std::ptr::from_ref)
                .collect();
            for (key, child) in node {
                collect_schema_children(
                    pointer_child(&path, key),
                    child,
                    &subresources,
                    &mut pending,
                );
            }
        }
    }

    fn classify(&mut self) {
        let mut pending = vec![SchemaVisit::default()];
        let mut visited = HashSet::new();
        let mut references = Vec::new();
        let original = self.original;
        while !pending.is_empty() {
            while let Some(mut visit) = pending.pop() {
                let Some(schema @ Value::Object(node)) = original.pointer(&visit.path) else {
                    continue;
                };
                let draft = self.enter_schema(&mut visit);
                if !visited.insert(visit.clone()) {
                    continue;
                }
                self.active.insert(visit.path.clone());
                let subresources = draft
                    .subresources_of(schema)
                    .map(std::ptr::from_ref)
                    .collect();
                let mut children = Vec::new();
                for (key, child) in node {
                    if !active_schema_keyword(draft, node, key) {
                        continue;
                    }
                    if let Some(kind) = active_reference(draft, key)
                        && let Some((resource, fragment)) = child.as_str().and_then(split_reference)
                    {
                        references.push(SchemaReference {
                            source: visit.clone(),
                            resource,
                            fragment,
                            kind,
                        });
                    } else if !matches!(key.as_str(), "$defs" | "definitions") {
                        collect_schema_children(
                            pointer_child(&visit.path, key),
                            child,
                            &subresources,
                            &mut children,
                        );
                    }
                }
                pending.extend(children.into_iter().map(|path| SchemaVisit {
                    path,
                    scope: visit.scope.clone(),
                }));
            }
            references.retain(|reference| {
                let Some(path) = self.reference_target(reference) else {
                    return true;
                };
                pending.push(SchemaVisit {
                    path,
                    scope: reference.source.scope.clone(),
                });
                false
            });
        }
    }

    fn enter_schema(&mut self, visit: &mut SchemaVisit) -> SchemaDraft {
        // The validator can resolve an ID in an inactive branch.
        self.discover_resources(visit.path.clone());
        let site = &self.resources[&visit.path];
        if visit.scope.recursive_anchor.is_none() && self.has_recursive_anchor(&site.resource_root)
        {
            visit.scope.recursive_anchor = Some(site.resource_root.clone());
        }
        if let Some(anchors) = self.anchors.get(&site.resource_root) {
            for (name, anchor) in anchors {
                if anchor.dynamic {
                    // An inner resource cannot override an anchor already in scope.
                    visit
                        .scope
                        .dynamic_anchors
                        .entry(name.clone())
                        .or_insert_with(|| anchor.path.clone());
                }
            }
        }
        site.draft
    }

    fn register_schema(&mut self, path: &str, schema: &Value) -> SchemaDraft {
        let enclosing = self.schema_at(path);
        let parent = enclosing.map_or("", |site| site.resource_root.as_str());
        let draft = enclosing
            .map_or_else(SchemaDraft::default, |site| site.draft)
            .detect(schema);
        let resource = draft.create_resource_ref(schema);
        let inherited_uri = self.resource_uris.get(parent).map(String::as_str);
        let uri = resource
            .id()
            .and_then(|id| resolve_schema_resource(inherited_uri, id))
            .filter(|uri| Some(uri.as_str()) != inherited_uri)
            .or_else(|| {
                if path.is_empty() {
                    resolve_schema_resource(None, "")
                } else {
                    None
                }
            });
        let base = if let Some(uri) = uri {
            self.resource_uris.insert(path.to_owned(), uri);
            path.to_owned()
        } else {
            parent.to_owned()
        };
        self.register_anchors(path, schema, &base, draft);
        self.resources.insert(
            path.to_owned(),
            SchemaSite {
                resource_root: base,
                draft,
            },
        );
        draft
    }

    fn register_anchors(&mut self, path: &str, schema: &Value, base: &str, draft: SchemaDraft) {
        let Some((registry, uri)) = self.registry.as_ref().zip(self.resource_uris.get(base)) else {
            return;
        };
        for (name, dynamic) in schema_anchors(draft, schema) {
            // A pointer can reach extension data without registering the anchors it contains.
            if registry.contains_anchor(uri, name, schema) {
                self.anchors
                    .entry(base.to_owned())
                    .or_default()
                    .entry(name.to_owned())
                    .and_modify(|anchor| anchor.dynamic |= dynamic)
                    .or_insert_with(|| SchemaAnchor {
                        path: path.to_owned(),
                        dynamic,
                    });
            }
        }
    }

    fn schema_at(&self, mut path: &str) -> Option<&SchemaSite> {
        loop {
            if let Some(site) = self.resources.get(path) {
                return Some(site);
            }
            let (parent, _) = path.rsplit_once('/')?;
            path = parent;
        }
    }

    fn local_base(&self, path: &str, resource: &str) -> Option<&str> {
        let base = self.schema_at(path)?.resource_root.as_str();
        if resource.is_empty() {
            return Some(base);
        }
        let uri =
            resolve_schema_resource(self.resource_uris.get(base).map(String::as_str), resource)?;
        let mut matches = self
            .resource_uris
            .iter()
            .filter(|(_, known)| **known == uri);
        let (path, _) = matches.next()?;
        matches.next().is_none().then_some(path.as_str())
    }

    fn reference_target(&self, reference: &SchemaReference<'_>) -> Option<String> {
        if reference.kind == SchemaReferenceKind::Recursive {
            let current = self.local_base(&reference.source.path, "")?;
            let target = if self.has_recursive_anchor(current) {
                reference
                    .source
                    .scope
                    .recursive_anchor
                    .as_deref()
                    .unwrap_or(current)
            } else {
                current
            };
            return Some(target.to_owned());
        }
        let base = self.local_base(&reference.source.path, reference.resource)?;
        let fragment = &reference.fragment;
        if fragment.is_empty() {
            Some(base.to_owned())
        } else if fragment.starts_with('/') {
            valid_pointer(fragment).then(|| format!("{base}{fragment}"))
        } else {
            let anchor = self.anchors.get(base)?.get(fragment)?;
            let target = if reference.kind == SchemaReferenceKind::Dynamic && anchor.dynamic {
                reference
                    .source
                    .scope
                    .dynamic_anchors
                    .get(fragment)
                    .unwrap_or(&anchor.path)
            } else {
                &anchor.path
            };
            Some(target.clone())
        }
    }

    fn has_recursive_anchor(&self, resource: &str) -> bool {
        self.original
            .pointer(resource)
            .and_then(|schema| schema.get("$recursiveAnchor"))
            .and_then(Value::as_bool)
            == Some(true)
    }

    fn fixed_key(&self, path: &str, key: &str) -> bool {
        self.resources.contains_key(path) && standard_schema_keyword(key)
    }

    fn mask(&self, value: &mut Value, path: &str) {
        match value {
            Value::Object(map) => {
                let scope = self
                    .resources
                    .get(path)
                    .zip(self.original.pointer(path).and_then(Value::as_object));
                for (key, child) in map.iter_mut() {
                    if let Some((site, original)) = scope {
                        let active = active_schema_keyword(site.draft, original, key);
                        if active
                            && (key != "type" || self.active.contains(path))
                            && fixed_schema_value(key, child)
                        {
                            continue;
                        }
                        if REFERENCE_KEYWORDS.contains(&key.as_str())
                            && let Value::String(reference) = child
                        {
                            self.mask_reference(
                                reference,
                                path,
                                active && active_reference(site.draft, key).is_some(),
                            );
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

    fn mask_reference(&self, reference: &mut String, path: &str, rewrite: bool) {
        if rewrite
            && let Some((resource, fragment)) = split_reference(reference)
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

fn schema_anchors(draft: SchemaDraft, schema: &Value) -> impl Iterator<Item = (&str, bool)> {
    let name = |key: &str| schema.get(key).and_then(Value::as_str);
    let anchor = |key: &str, dynamic| name(key).map(|name| (name, dynamic));
    let names = match draft {
        SchemaDraft::Draft201909 => [anchor("$anchor", false), None],
        SchemaDraft::Draft202012 | SchemaDraft::Unknown => {
            [anchor("$anchor", false), anchor("$dynamicAnchor", true)]
        },
        _ => [
            name(draft.id_keyword())
                .and_then(|id| id.strip_prefix('#'))
                .map(|name| (name, false)),
            None,
        ],
    };
    names.into_iter().flatten()
}

fn active_reference(draft: SchemaDraft, key: &str) -> Option<SchemaReferenceKind> {
    match key {
        "$ref" => Some(SchemaReferenceKind::Static),
        "$recursiveRef" if draft == SchemaDraft::Draft201909 => {
            Some(SchemaReferenceKind::Recursive)
        },
        "$dynamicRef" if matches!(draft, SchemaDraft::Draft202012 | SchemaDraft::Unknown) => {
            Some(SchemaReferenceKind::Dynamic)
        },
        _ => None,
    }
}

fn active_schema_keyword(draft: SchemaDraft, schema: &Map<String, Value>, key: &str) -> bool {
    if draft <= SchemaDraft::Draft7 && schema.contains_key("$ref") {
        // Siblings do not validate an instance, but resource declarations can
        // still name targets of an active reference.
        return matches!(
            key,
            "$ref" | "$defs" | "definitions" | "$schema" | "$id" | "id"
        );
    }
    match key {
        // The validator reports this subschema as an annotation.
        "contentSchema" => false,
        "then" | "else" => draft >= SchemaDraft::Draft7 && schema.contains_key("if"),
        "if" => {
            draft >= SchemaDraft::Draft7
                && (schema.contains_key("then") || schema.contains_key("else"))
        },
        "additionalItems" => {
            draft <= SchemaDraft::Draft201909 && schema.get("items").is_some_and(Value::is_array)
        },
        _ => true,
    }
}

fn fixed_schema_value(key: &str, value: &Value) -> bool {
    fn type_name(value: &Value) -> bool {
        matches!(
            value.as_str(),
            Some("array" | "boolean" | "integer" | "null" | "number" | "object" | "string")
        )
    }
    match key {
        "type" => {
            type_name(value)
                || value
                    .as_array()
                    .is_some_and(|types| types.iter().all(type_name))
        },
        "$schema" => value
            .as_str()
            .is_some_and(|uri| SchemaDraft::from_schema_uri(uri) != SchemaDraft::Unknown),
        _ => false,
    }
}

fn collect_schema_children(
    path: String,
    child: &Value,
    subresources: &HashSet<*const Value>,
    children: &mut Vec<String>,
) {
    let is_schema = |value: &Value| subresources.contains(&std::ptr::from_ref(value));
    if is_schema(child) {
        children.push(path);
    } else if let Some(map) = child.as_object() {
        children.extend(
            map.iter()
                .filter(|(_, value)| is_schema(value))
                .map(|(key, _)| pointer_child(&path, key)),
        );
    } else if let Some(items) = child.as_array() {
        children.extend(
            items
                .iter()
                .enumerate()
                .filter(|(_, value)| is_schema(value))
                .map(|(index, _)| pointer_child(&path, &index.to_string())),
        );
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
    let (resource, fragment) = reference.split_once('#').unwrap_or((reference, ""));
    Some((resource, decode_fragment(fragment)?))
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
