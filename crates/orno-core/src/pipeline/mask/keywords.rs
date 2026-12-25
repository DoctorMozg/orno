//! JSON Schema keyword classification and draft-aware subschema traversal.

use std::collections::HashSet;

use serde_json::{Map, Value};

use super::super::schema::SchemaDraft;
use super::pointer::pointer_child;

pub(super) const REFERENCE_KEYWORDS: [&str; 3] = ["$ref", "$recursiveRef", "$dynamicRef"];

pub(super) enum SchemaReferenceKind {
    Static,
    Dynamic,
    Recursive,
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

pub(super) fn standard_schema_keyword(keyword: &str) -> bool {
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

pub(super) fn active_schema_edges<'a>(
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

pub(super) fn active_reference(draft: SchemaDraft, key: &str) -> Option<SchemaReferenceKind> {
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

pub(super) fn active_schema_keyword(
    draft: SchemaDraft,
    schema: &Map<String, Value>,
    key: &str,
) -> bool {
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

pub(super) fn fixed_schema_value(key: &str, value: &Value) -> bool {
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

pub(super) fn collect_schema_children(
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
