//! Reference-aware JSON Schema masking for agent output and callback input schemas.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashSet};

use serde_json::Value;

use crate::events::Redactor;

use super::super::schema::{
    SchemaDraft, SchemaUri, resolve_schema_resource, schema_reference_registry,
};
use super::keywords::{
    REFERENCE_KEYWORDS, SchemaReferenceKind, active_reference, active_schema_edges,
    active_schema_keyword, collect_schema_children, fixed_schema_value, standard_schema_keyword,
};
use super::plan::{key_aliases, mask_name, rename_keys};
use super::pointer::{
    decode_fragment, encode_pointer_fragment, pointer_child, push_pointer_token, split_reference,
    valid_pointer,
};
use super::scope_index::schema_object_paths;

pub(super) fn mask_output_schema(
    redactor: &Redactor,
    reference_redactor: &Redactor,
    schema: &mut Value,
) {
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
        reference_redactor,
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

struct SchemaMask<'a> {
    redactor: &'a Redactor,
    reference_redactor: &'a Redactor,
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
        let mut redactor = self.redactor;
        if rewrite
            && let Some((resource, fragment)) = split_reference(reference)
            && let Some(base) = self.local_base(path, resource)
        {
            let masked = if fragment.starts_with('/') {
                self.mask_pointer(base, &fragment)
            } else {
                self.aliases.get(&fragment).cloned()
            };
            if let Some(masked) = masked {
                // A resolved pointer keeps schema keywords. Its dynamic keys already use aliases.
                if fragment.starts_with('/')
                    && matches!(self.redactor.redact(resource), Cow::Borrowed(_))
                    && decode_fragment(resource).is_some_and(|resource| {
                        matches!(self.redactor.redact(&resource), Cow::Borrowed(_))
                    })
                {
                    redactor = self.reference_redactor;
                }
                if masked != fragment {
                    *reference = format!("{resource}{}", encode_pointer_fragment(&masked));
                }
            }
        }
        // An alias can still leave a credential spanning multiple pointer tokens.
        // Rewriting those tokens independently could point at a different schema.
        let contains_secret = |text: &str| matches!(redactor.redact(text), Cow::Owned(_));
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
