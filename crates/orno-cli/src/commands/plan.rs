use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;

use anyhow::{Context, Result};
use orno_core::events::Redactor;
use orno_core::pipeline::schema::{
    SchemaDraft, SchemaRegistry, SchemaUri, resolve_schema_resource, schema_reference_registry,
};
use orno_core::pipeline::{McpServerConfig, PipelineSpec};
use serde_json::{Map, Value};

use super::run::RunFlags;
use super::run::secrets::provider_key_values;
use super::script;

/// Prints the validated plan inspection as sorted, pretty JSON.
pub async fn run(path: &Path, flags: &RunFlags) -> Result<()> {
    let loaded = script::load_script(path, flags).await?;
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
    // Run-time redaction misses literals under declared names; inspection masks them too.
    let declared_env_literals = spec
        .commands
        .values()
        .map(|command| &command.env)
        .chain(stdio_env)
        .flatten()
        .filter(|(key, _)| declared.contains(key))
        .filter_map(|(_, value)| value.literal())
        .map(str::to_owned);
    // Number the entries so equally named slots in different scopes all contribute.
    let patterns = secrets
        .values()
        .chain(providers.values())
        .cloned()
        .chain(spec.literal_credentials().into_values())
        .chain(declared_env_literals)
        .enumerate()
        .map(|(index, value)| (index.to_string(), value))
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
            if let Some(bash_env) = agent["policy"].get_mut("bash_env") {
                mask_credentials(redactor, bash_env, "set", configured, |_| true);
            }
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
            if let Some(tool) = command.get_mut("tool") {
                mask_fields(redactor, tool, &["description"]);
            }
            mask_credentials(redactor, command, "env", configured, |key| {
                credential_env_key(key, declared)
            });
        }
    }
    mask_callback_tools(redactor, plan);
    if let Some(git) = plan.get_mut("git") {
        mask_fields(redactor, git, &["repo", "merge_into"]);
    }
    if let Some(tools) = plan.pointer_mut("/middleware/defaults/context_budget/tools") {
        mask_names(redactor, &tool_aliases, tools);
    }
}

fn mask_callback_tools(redactor: &Redactor, plan: &mut Value) {
    let Some(tools) = plan
        .get_mut("callback_tools")
        .and_then(Value::as_object_mut)
    else {
        return;
    };
    for tool in tools.values_mut() {
        mask_fields(redactor, tool, &["description"]);
        if let Some(schema) = tool.get_mut("input_schema") {
            mask_output_schema(redactor, schema);
        }
    }
}

fn credential_env_key(key: &str, declared: &[String]) -> bool {
    declared.iter().any(|name| name == key) || orno_core::pipeline::credential_env_key(key)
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
        resource_uris: BTreeMap::new(),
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
    resources: BTreeMap<String, SchemaSite>,
    resource_uris: BTreeMap<String, String>,
    active: HashSet<String>,
}

struct SchemaSite {
    resource_root: String,
    draft: SchemaDraft,
}

enum SchemaReferenceKind {
    Static,
    Dynamic,
    Recursive,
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
        let original = self.original;
        self.discover_resources(String::new());
        self.active.insert(String::new());
        let Some((registry, base, draft)) = schema_reference_registry(original) else {
            return;
        };
        let resolver = registry.resolver(base);
        let Ok(resolver) = resolver.in_subresource(draft.create_resource_ref(original)) else {
            return;
        };
        let (paths, mut scope_index) = schema_object_paths(original);
        let mut pending = vec![(original, resolver, draft)];
        let mut visited = HashSet::new();
        while let Some((schema, resolver, draft)) = pending.pop() {
            let address = std::ptr::from_ref(schema);
            let Some(path) = paths.get(&address) else {
                continue;
            };
            let scope = resolver.dynamic_scope();
            let bindings = scope_index.bindings(&registry, scope.iter().map(SchemaUri::as_str));
            let identity = (address, resolver.base_uri(), bindings, draft);
            if !visited.insert(identity) {
                continue;
            }
            self.discover_resources(path.clone());
            self.active.insert(path.clone());
            let (children, references) = active_schema_edges(draft, schema, path);
            for child in children
                .into_iter()
                .filter_map(|path| original.pointer(&path))
            {
                let draft = draft.detect(child);
                if let Ok(next) = resolver.descend_into(draft.create_resource_ref(child)) {
                    pending.push((child, next, draft));
                }
            }
            for (kind, reference) in references {
                let lookup = match kind {
                    SchemaReferenceKind::Static => resolver.lookup(reference),
                    SchemaReferenceKind::Dynamic => resolver.lookup_dynamic_ref(reference),
                    SchemaReferenceKind::Recursive => resolver.lookup_recursive_ref(),
                };
                if let Ok(target) = lookup {
                    pending.push(target.into_inner());
                }
            }
        }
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
        self.resources.insert(
            path.to_owned(),
            SchemaSite {
                resource_root: base,
                draft,
            },
        );
        draft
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

#[derive(Debug, Default, Eq, Hash, PartialEq)]
struct ScopeBindings<'a> {
    dynamic: BTreeMap<&'a str, String>,
    recursive: Option<String>,
    empty: bool,
}

#[derive(Default)]
struct ScopeIndex<'a> {
    anchor_names: BTreeSet<&'a str>,
    dynamic: bool,
    recursive: bool,
    resources: BTreeMap<String, ResourceBindings<'a>>,
}

#[derive(Default)]
struct ResourceBindings<'a> {
    dynamic: Vec<&'a str>,
    recursive: bool,
}

impl<'a> ScopeIndex<'a> {
    fn bindings<'scope>(
        &mut self,
        registry: &SchemaRegistry<'_>,
        innermost_first: impl Iterator<Item = &'scope str>,
    ) -> ScopeBindings<'a> {
        let mut key = ScopeBindings::default();
        if !self.dynamic && !self.recursive {
            return key;
        }
        let scope: Vec<_> = innermost_first.collect();
        key.empty = scope.is_empty();
        // The resolver selects the outermost matching anchor. An empty scope also
        // affects whether a reference starts a new scope.
        for uri in scope.into_iter().rev() {
            let resource = self
                .resources
                .entry(uri.to_owned())
                .or_insert_with(|| resource_bindings(registry, uri, &self.anchor_names));
            if self.dynamic {
                for &name in &resource.dynamic {
                    key.dynamic.entry(name).or_insert_with(|| uri.to_owned());
                }
            }
            if self.recursive && resource.recursive && key.recursive.is_none() {
                key.recursive = Some(uri.to_owned());
            }
        }
        key
    }
}

fn resource_bindings<'a>(
    registry: &SchemaRegistry<'_>,
    uri: &str,
    anchor_names: &BTreeSet<&'a str>,
) -> ResourceBindings<'a> {
    let Ok(base) = SchemaUri::parse(uri.to_owned()) else {
        return ResourceBindings::default();
    };
    let resolver = registry.resolver(base);
    let dynamic = anchor_names
        .iter()
        .copied()
        .filter(|name| {
            resolver.lookup(&format!("#{name}")).is_ok_and(|target| {
                let (schema, _, draft) = target.into_inner();
                matches!(draft, SchemaDraft::Draft202012 | SchemaDraft::Unknown)
                    && schema.get("$dynamicAnchor").and_then(Value::as_str) == Some(*name)
            })
        })
        .collect();
    let recursive = resolver.lookup("#").is_ok_and(|target| {
        target
            .contents()
            .get("$recursiveAnchor")
            .and_then(Value::as_bool)
            == Some(true)
    });
    ResourceBindings { dynamic, recursive }
}

fn schema_object_paths(schema: &Value) -> (BTreeMap<*const Value, String>, ScopeIndex<'_>) {
    let mut paths = BTreeMap::new();
    let mut scope = ScopeIndex::default();
    let mut pending = vec![(schema, String::new())];
    while let Some((value, path)) = pending.pop() {
        match value {
            Value::Object(object) => {
                scope.dynamic |= object
                    .get("$dynamicRef")
                    .and_then(Value::as_str)
                    .is_some_and(|value| !value.is_empty());
                scope.recursive |= object.get("$recursiveRef").is_some_and(Value::is_string);
                if let Some(name) = object.get("$dynamicAnchor").and_then(Value::as_str) {
                    scope.anchor_names.insert(name);
                }
                pending.extend(
                    object
                        .iter()
                        .map(|(key, child)| (child, pointer_child(&path, key))),
                );
                paths.insert(std::ptr::from_ref(value), path);
            },
            Value::Array(items) => pending.extend(
                items
                    .iter()
                    .enumerate()
                    .map(|(index, child)| (child, pointer_child(&path, &index.to_string()))),
            ),
            _ => {},
        }
    }
    (paths, scope)
}

fn active_schema_edges<'a>(
    draft: SchemaDraft,
    schema: &'a Value,
    path: &str,
) -> (Vec<String>, Vec<(SchemaReferenceKind, &'a str)>) {
    let mut children = Vec::new();
    let mut references = Vec::new();
    if let Value::Object(node) = schema {
        let subresources = draft
            .subresources_of(schema)
            .map(std::ptr::from_ref)
            .collect();
        for (key, child) in node {
            if !active_schema_keyword(draft, node, key) {
                continue;
            }
            if let Some(kind) = active_reference(draft, key)
                && let Some(reference) = child.as_str()
            {
                if !reference.is_empty() || matches!(kind, SchemaReferenceKind::Recursive) {
                    references.push((kind, reference));
                }
            } else if !matches!(key.as_str(), "$defs" | "definitions") {
                collect_schema_children(
                    pointer_child(path, key),
                    child,
                    &subresources,
                    &mut children,
                );
            }
        }
    }
    (children, references)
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn schema_visit_keys_keep_only_observable_scope_bindings() {
        let mut schema = json!({
            "$id": "https://example.invalid/root.json",
            "$defs": {
                "left": { "$id": "left.json", "$dynamicAnchor": "tag" },
                "right": { "$id": "right.json", "$dynamicAnchor": "tag" },
                "plain": { "$id": "plain.json" }
            }
        });
        let left = "https://example.invalid/left.json";
        let right = "https://example.invalid/right.json";
        let plain = "https://example.invalid/plain.json";
        {
            let (registry, _, _) = schema_reference_registry(&schema).unwrap();
            let (_, mut index) = schema_object_paths(&schema);
            assert_eq!(
                index.bindings(&registry, [left, right, plain].into_iter()),
                index.bindings(&registry, [right, plain, left].into_iter())
            );
        }

        schema["$dynamicRef"] = json!("left.json#tag");
        let (registry, _, _) = schema_reference_registry(&schema).unwrap();
        let (_, mut index) = schema_object_paths(&schema);
        let right_outer = index.bindings(&registry, [left, plain, right].into_iter());
        assert_eq!(right_outer.dynamic["tag"], right);
        assert_eq!(
            right_outer,
            index.bindings(&registry, [plain, left, right].into_iter())
        );
        assert_ne!(
            right_outer,
            index.bindings(&registry, [right, plain, left].into_iter())
        );
    }

    #[test]
    fn plan_masks_bash_env_set_and_command_tool_description() {
        const LITERAL: &str = "bash-env-literal-canary-4d8w";
        const SECRET: &str = "bash-env-secret-canary-2h6p";
        let scrub = |err: String| {
            err.replace(LITERAL, "<literal>")
                .replace(SECRET, "<secret>")
        };
        let plan = json!({
            "budget": { "max_agent_calls": 1, "timeout_secs": 60 },
            "agents": { "a": {
                "model": "m", "provider": "openai", "allowed_tools": ["Bash"],
                "policy": {
                    "max_iterations": 3, "max_total_tokens": 1000, "max_tool_calls": 5,
                    "max_subagent_depth": 0, "allow_mutations": true, "allow_network": true,
                    "max_parse_retries": 0,
                    "bash_env": { "set": {
                        "MODE": LITERAL,
                        "API_KEY": { "$secret": "TOKEN", "prefix": format!("Bearer {SECRET} ") },
                    } },
                },
            } },
            "commands": { "lint": {
                "argv": ["lint"],
                "tool": {
                    "description": format!("Lints with {LITERAL} and {SECRET}"),
                    "effect": "mutations",
                },
            } },
        });
        let declared = vec!["TOKEN".to_string()];
        let secrets = BTreeMap::from([("TOKEN".to_string(), SECRET.to_string())]);
        let spec = PipelineSpec::from_plan_value(plan, &declared)
            .unwrap_or_else(|err| panic!("valid spec: {}", scrub(err.to_string())));

        let mut value = spec.to_plan_display_value().expect("serializes");
        let configured = value.get("middleware").is_some();
        let redactor = inspection_redactor(&spec, &secrets, &declared, configured);
        mask_plan_values(&redactor, &declared, &mut value, configured);
        let output = serde_json::to_string_pretty(&value).expect("serializes");

        // `assert!` with fixed messages throughout, so a failure never prints a canary.
        // The whole-output check also covers the handle prefix and the description.
        assert!(
            !output.contains(LITERAL) && !output.contains(SECRET),
            "orno plan output leaks a bash_env.set or description credential"
        );
        let set = &value["agents"]["a"]["policy"]["bash_env"]["set"];
        assert!(
            set["MODE"] == json!("***") && set["API_KEY"]["$secret"] == json!("TOKEN"),
            "bash_env.set shows the literal as `***` and keeps the handle by name"
        );
        let prefix = set["API_KEY"]["prefix"].as_str().unwrap_or_default();
        assert!(
            prefix.starts_with("Bearer "),
            "bash_env.set keeps the handle prefix text around the masked secret"
        );
        let description = value["commands"]["lint"]["tool"]["description"]
            .as_str()
            .unwrap_or_default();
        assert!(
            description.starts_with("Lints with ") && description.contains(" and "),
            "the command tool description keeps its non-secret text"
        );
    }

    /// Agent `a` may call `callback.lookup`; `literal` is a `bash_env.set` value, and both
    /// canaries sit in the tool's description and `secret` inside its `input_schema`.
    fn callback_plan(literal: &str, secret: &str) -> Value {
        json!({
            "budget": { "max_agent_calls": 1, "timeout_secs": 60 },
            "agents": { "a": {
                "model": "m", "provider": "openai", "allowed_tools": ["Bash", "callback.lookup"],
                "policy": {
                    "max_iterations": 3, "max_total_tokens": 1000, "max_tool_calls": 5,
                    "max_subagent_depth": 0, "allow_mutations": true, "allow_network": true,
                    "max_parse_retries": 0,
                    "bash_env": { "set": { "MODE": literal } },
                },
            } },
            "callback_tools": { "lookup": {
                "description": format!("Looks users up with {literal} and {secret}"),
                "input_schema": {
                    "type": "object",
                    "properties": { "q": {
                        "type": "string",
                        "description": format!("Name to send to {secret}"),
                    } },
                    "required": ["q"],
                },
                "effect": "read_only",
            } },
        })
    }

    #[test]
    fn plan_masks_callback_tools_text() {
        const LITERAL: &str = "callback-literal-canary-7q3k";
        const SECRET: &str = "callback-secret-canary-9z1m";
        let scrub = |err: String| {
            err.replace(LITERAL, "<literal>")
                .replace(SECRET, "<secret>")
        };
        let plan = callback_plan(LITERAL, SECRET);
        let declared = vec!["TOKEN".to_string()];
        let secrets = BTreeMap::from([("TOKEN".to_string(), SECRET.to_string())]);
        let spec = PipelineSpec::from_plan_value(plan, &declared)
            .unwrap_or_else(|err| panic!("valid spec: {}", scrub(err.to_string())));

        let mut value = spec.to_plan_display_value().expect("serializes");
        let configured = value.get("middleware").is_some();
        let redactor = inspection_redactor(&spec, &secrets, &declared, configured);
        mask_plan_values(&redactor, &declared, &mut value, configured);
        let output = serde_json::to_string_pretty(&value).expect("serializes");

        // Fixed assertion messages, so a failure never prints a canary.
        assert!(
            !output.contains(LITERAL) && !output.contains(SECRET),
            "orno plan output leaks a callback tool description or input_schema credential"
        );
        let tool = &value["callback_tools"]["lookup"];
        let description = tool["description"].as_str().unwrap_or_default();
        assert!(
            description.starts_with("Looks users up with ") && description.contains(" and "),
            "the callback tool description keeps its non-secret text"
        );
        let schema = &tool["input_schema"];
        assert!(
            schema["type"] == json!("object")
                && schema["properties"]["q"]["type"] == json!("string")
                && schema["required"] == json!(["q"]),
            "the input_schema keeps its structure and property names"
        );
        let property = schema["properties"]["q"]["description"]
            .as_str()
            .unwrap_or_default();
        assert!(
            property.starts_with("Name to send to "),
            "a schema string keeps its non-secret text"
        );
    }
}
