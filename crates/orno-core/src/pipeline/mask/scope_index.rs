//! Dynamic and recursive JSON Schema scope tracking during reference traversal.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use super::super::schema::{SchemaDraft, SchemaRegistry, SchemaUri};
use super::pointer::pointer_child;

#[derive(Debug, Default, Eq, Hash, PartialEq)]
pub(super) struct ScopeBindings<'a> {
    pub(super) dynamic: BTreeMap<&'a str, String>,
    recursive: Option<String>,
    empty: bool,
}

#[derive(Default)]
pub(super) struct ScopeIndex<'a> {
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
    pub(super) fn bindings<'scope>(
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

pub(super) fn schema_object_paths(
    schema: &Value,
) -> (BTreeMap<*const Value, String>, ScopeIndex<'_>) {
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
