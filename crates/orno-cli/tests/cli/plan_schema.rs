//! Output schemas masked and rewritten in printed plans.

use super::*;

fn inspect_schema(schema: &Value, credential: &str, configured: bool) -> Value {
    let mut worker = agent("openai", &strict_policy());
    worker["policy"]["max_tool_calls"] = json!(1);
    worker["headers"] = json!({ "Authorization": credential });
    worker["output_schema"] = schema.clone();
    let mut spec = json!({ "agents": { "worker": worker }, "budget": budget() });
    if configured {
        spec["middleware"] =
            json!({ "context_budget": { "window_tokens": 4096, "completion_reserve": 128 } });
    }
    let (_dir, path) = write_script(&[], &spec, "");
    let output = orno().args(["plan", &path]).assert().success();
    let mut plan: Value = serde_json::from_slice(&output.get_output().stdout).unwrap();
    assert_eq!(plan["middleware"].is_object(), configured);
    assert_eq!(plan["agents"]["worker"]["headers"]["Authorization"], "***");
    plan["agents"]["worker"]["output_schema"].take()
}

#[test]
fn plan_schema_masks_credentials_spanning_reference_tokens() {
    let credential = "review-group/nested-entry";
    let schema = json!({
        "type": "object",
        "properties": {
            "plain": { "$ref": "#/x-review-group~1nested-entry" },
            "encoded": { "$ref": "#/x-encoded" }
        },
        "x-review-group/nested-entry": { "$ref": "#/x-container/review-group/nested-entry" },
        "x-***": { "type": "boolean" },
        "x-encoded": { "$ref": "#/x-container/review-group/%6Eested-entry" },
        "x-container": { "review-group": { "nested-entry": { "type": "string" } } }
    });
    for configured in [false, true] {
        let plan = inspect_schema(&schema, credential, configured);
        assert_eq!(plan["properties"]["plain"]["$ref"], "#/x-***%232");
        assert_eq!(plan["x-***"]["type"], "boolean");
        assert_eq!(plan["x-***#2"]["$ref"], "***");
        assert_eq!(plan["x-encoded"]["$ref"], "***");
        assert_eq!(plan["x-container"], schema["x-container"]);
    }
}

#[test]
fn plan_schema_keeps_reference_shaped_literal_data() {
    let schema = json!({
        "type": "object",
        "properties": { "field": {
            "const": { "$ref": "#/asset~2region" },
            "default": { "$ref": "#/x-unreached" },
            "examples": [{ "$recursiveRef": "#/asset~2region", "$dynamicRef": 1 }]
        } },
        "x-unreached": { "type": "credential-canary", "$ref": "#/asset~2region" }
    });
    for configured in [false, true] {
        let plan = inspect_schema(&schema, "credential-canary", configured);
        assert_eq!(plan["properties"]["field"], schema["properties"]["field"]);
        assert_eq!(
            plan["x-unreached"],
            json!({ "type": "***", "$ref": "#/asset~2region" })
        );
    }
}

#[test]
fn plan_schema_rewrites_reachable_self_uri_chains() {
    let schema = json!({
        "$id": "https://example.invalid/root.json",
        "type": "object",
        "allOf": [{ "$ref": "#/x-entry/0" }],
        "x-entry": [{
            "if": { "$ref": "root.json#/x-%73ample-credential" },
            "then": { "$ref": "https://example.invalid/root.json#/x-sample-credential" },
            "else": { "$recursiveRef": "https://elsewhere.invalid/root.json#/x-foreign" }
        }],
        "x-***": { "type": "boolean" },
        "x-foreign": { "type": "sample-credential" },
        "x-sample-credential": {
            "type": "string",
            "not": { "$ref": "#/x-entry/0" }
        }
    });
    for configured in [false, true] {
        let plan = inspect_schema(&schema, "sample-credential", configured);
        let entry = &plan["x-entry"][0];
        for (keyword, resource) in [
            ("if", "root.json"),
            ("then", "https://example.invalid/root.json"),
        ] {
            let reference = entry[keyword]["$ref"].as_str().unwrap();
            assert_eq!(reference, format!("{resource}#/x-***%232"));
            let (_, pointer) = reference.split_once('#').unwrap();
            let pointer = pointer.replace("%23", "#");
            let target = plan.pointer(&pointer).unwrap();
            assert_eq!(target["type"], "string");
            assert_eq!(target["not"]["$ref"], "#/x-entry/0");
        }
        assert_eq!(entry["else"], schema["x-entry"][0]["else"]);
        assert_eq!(plan["x-foreign"]["type"], "***");
        assert_eq!(plan["x-***"]["type"], "boolean");
    }
}

#[test]
fn plan_schema_rewrites_references_into_embedded_resources() {
    let schema = json!({
        "$id": "https://example.invalid/schema/root.json",
        "type": "object",
        "properties": {
            "relative": { "$ref": "child.json#/$defs/x-%73ample-credential" },
            "absolute": { "$ref": "https://example.invalid/schema/child.json#/$defs/x-sample-credential" }
        },
        "$defs": { "child": {
            "$id": "child.json",
            "allOf": [{ "$ref": "/schema/child.json#/$defs/x-sample-credential" }],
            "$defs": {
                "x-***": { "type": "boolean" },
                "x-sample-credential": { "type": "string" },
                "same-resource": { "$id": "", "$ref": "#/$defs/x-%73ample-credential" }
            }
        } }
    });
    for configured in [false, true] {
        let plan = inspect_schema(&schema, "sample-credential", configured);
        assert_eq!(
            plan["properties"]["relative"]["$ref"],
            "child.json#/$defs/x-***%232"
        );
        assert_eq!(
            plan["properties"]["absolute"]["$ref"],
            "https://example.invalid/schema/child.json#/$defs/x-***%232"
        );
        let child = &plan["$defs"]["child"];
        assert_eq!(
            child["allOf"][0]["$ref"],
            "/schema/child.json#/$defs/x-***%232"
        );
        assert_eq!(child["$defs"]["x-***"]["type"], "boolean");
        assert_eq!(child["$defs"]["x-***#2"]["type"], "string");
        assert_eq!(child["$defs"]["same-resource"]["$ref"], "#/$defs/x-***%232");
    }
}

#[test]
fn plan_schema_masks_data_behind_inactive_keywords() {
    let schema = json!({
        "$id": "https://example.invalid/schema/root.json",
        "type": "object",
        "then": { "$ref": "child.json#/x-literal" },
        "$defs": { "child": { "$id": "child.json", "x-literal": { "type": "sample-credential" } } }
    });
    let draft7 = json!({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "type": "object",
        "$dynamicRef": "#/x-literal",
        "x-literal": { "type": "sample-credential" }
    });
    for configured in [false, true] {
        let plan = inspect_schema(&schema, "sample-credential", configured);
        assert_eq!(plan["$defs"]["child"]["x-literal"]["type"], "***");
        let plan = inspect_schema(&draft7, "sample-credential", configured);
        assert_eq!(plan["x-literal"]["type"], "***");
        let mut inactive = schema.clone();
        inactive["$defs"]["child"]["x-literal"]["type"] = json!("string");
        let plan = inspect_schema(&inactive, "string", configured);
        assert_eq!(plan["$defs"]["child"]["x-literal"]["type"], "***");
    }
}

#[test]
fn plan_schema_masks_content_annotations_until_referenced() {
    for draft in ["2019-09", "2020-12"] {
        let mut schema = json!({
            "$schema": format!("https://json-schema.org/draft/{draft}/schema"),
            "type": "object",
            "contentMediaType": "application/json",
            "contentSchema": { "type": "string", "allOf": [{ "$ref": "#/x-extra" }] },
            "x-extra": { "type": "string" }
        });
        for configured in [false, true] {
            let plan = inspect_schema(&schema, "string", configured);
            assert_eq!(plan["contentSchema"]["type"], "***");
            assert_eq!(plan["x-extra"]["type"], "***");
        }
        schema["properties"] = json!({ "active": { "$ref": "#/contentSchema" } });
        for configured in [false, true] {
            let plan = inspect_schema(&schema, "string", configured);
            assert_eq!(plan["contentSchema"], schema["contentSchema"]);
            assert_eq!(plan["x-extra"], schema["x-extra"]);
        }
    }
}

#[test]
fn plan_schema_respects_legacy_ref_siblings_and_tuple_items() {
    let schema = json!({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "type": "object",
        "properties": {
            "reference": {
                "$ref": "#/definitions/actual",
                "type": "string",
                "allOf": [{ "$ref": "#/x-ignored" }],
                "if": true,
                "then": { "$ref": "#/x-conditional" }
            },
            "array": { "additionalItems": { "$ref": "#/x-no-tuple" } },
            "tuple": { "items": [{ "type": "integer" }], "additionalItems": { "$ref": "#/x-active" } }
        },
        "definitions": {
            "actual": { "type": "number" },
            "unused": { "$ref": "#/x-unused" }
        },
        "x-ignored": { "type": "string" },
        "x-conditional": { "type": "string" },
        "x-no-tuple": { "type": "string" },
        "x-unused": { "type": "string" },
        "x-active": { "type": "string" }
    });
    for configured in [false, true] {
        let plan = inspect_schema(&schema, "string", configured);
        assert_eq!(
            plan["properties"]["reference"]["$ref"],
            "#/definitions/actual"
        );
        assert_eq!(plan["properties"]["reference"]["type"], "***");
        for key in ["x-ignored", "x-conditional", "x-no-tuple", "x-unused"] {
            assert_eq!(plan[key]["type"], "***", "inactive extension {key}");
        }
        assert_eq!(plan["x-active"]["type"], "string");
    }
}

#[test]
fn plan_schema_indexes_resources_in_ignored_branches() {
    for draft in ["04", "06", "07"] {
        let id = if draft == "04" { "id" } else { "$id" };
        let schema = json!({
            "$schema": format!("http://json-schema.org/draft-{draft}/schema#"),
            (id): "https://example.invalid/schema/root.json",
            "type": "object",
            "properties": {
                "reference": {
                    "$ref": "child.json#/definitions/entry-%72eview-canary",
                    "allOf": [{ (id): "child.json", "definitions": {
                        "entry-review-canary": { "type": "number" },
                        "entry-***": { "type": "boolean" }
                    } }]
                },
                "inactive": { "additionalItems": { (id): "other.json", "definitions": {
                    "entry-review-canary": { "type": "number" }
                } } },
                "other": { "$ref": "other.json#/definitions/entry-review-canary" }
            }
        });
        for configured in [false, true] {
            let plan = inspect_schema(&schema, "review-canary", configured);
            let reference = &plan["properties"]["reference"];
            assert_eq!(reference["$ref"], "child.json#/definitions/entry-***%232");
            assert_eq!(
                reference["allOf"][0]["definitions"]["entry-***#2"]["type"],
                "number"
            );
            assert_eq!(
                reference["allOf"][0]["definitions"]["entry-***"]["type"],
                "boolean"
            );
            assert_eq!(
                plan["properties"]["other"]["$ref"],
                "other.json#/definitions/entry-***%232"
            );
        }
    }
}

#[test]
fn plan_schema_preserves_referenced_resource_and_anchor_types() {
    for draft in ["04", "06", "07"] {
        let id = if draft == "04" { "id" } else { "$id" };
        let schema = json!({
            "$schema": format!("http://json-schema.org/draft-{draft}/schema#"),
            (id): "https://example.invalid/root.json",
            "type": "object",
            "properties": {
                "whole": { "$ref": "types.json" },
                "empty_fragment": { "$ref": "other.json#" },
                "named": { "$ref": "#text" }
            },
            "definitions": {
                "whole": { (id): "types.json", "type": "string" },
                "empty_fragment": { (id): "other.json", "type": "string" },
                "named": { (id): "#text", "type": "string" },
                "unused": { "type": "string" }
            }
        });
        for configured in [false, true] {
            let plan = inspect_schema(&schema, "string", configured);
            assert_eq!(plan["properties"], schema["properties"]);
            for target in ["whole", "empty_fragment", "named"] {
                assert_eq!(plan["definitions"][target], schema["definitions"][target]);
            }
            assert_eq!(plan["definitions"]["unused"]["type"], "***");
        }
    }

    let schema = json!({
        "$id": "https://example.invalid/root.json",
        "type": "object",
        "properties": {
            "named": { "$ref": "#text" },
            "embedded": { "$dynamicRef": "types.json#text" }
        },
        "$defs": {
            "named": { "$anchor": "text", "type": "string" },
            "embedded": { "$id": "types.json", "$dynamicAnchor": "text", "type": "string" }
        }
    });
    for configured in [false, true] {
        let plan = inspect_schema(&schema, "string", configured);
        assert_eq!(plan, schema);
    }
}

#[test]
fn plan_schema_preserves_dynamically_scoped_anchor_types() {
    for chained in [false, true] {
        for keyword in ["$dynamicRef", "$ref"] {
            let reference = json!({ (keyword): "child.json#tag" });
            let mut schema = json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "$id": "https://example.invalid/root.json",
                "type": "object",
                "properties": { "field": reference },
                "$defs": {
                    "outer": { "$dynamicAnchor": "tag", "type": "string" },
                    "child": { "$id": "child.json", "$dynamicAnchor": "tag", "type": "number" },
                    "unrelated": { "$id": "other.json", "$dynamicAnchor": "tag", "type": "string" }
                }
            });
            if chained {
                schema["properties"]["field"] = json!({ "$ref": "delegate.json" });
                schema["$defs"]["delegate"] =
                    json!({ "$id": "delegate.json", "allOf": [reference] });
            }
            let outer = if keyword == "$dynamicRef" {
                "string"
            } else {
                "***"
            };
            for configured in [false, true] {
                let plan = inspect_schema(&schema, "string", configured);
                assert_eq!(
                    plan["$defs"]["outer"]["type"], outer,
                    "{keyword}, chained={chained}"
                );
                assert_eq!(plan["$defs"]["child"]["type"], "number");
                assert_eq!(plan["$defs"]["unrelated"]["type"], "***");
            }
        }
    }
}

#[test]
fn plan_schema_ignores_unregistered_dynamic_anchors_in_extensions() {
    let schema = json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "https://example.invalid/root.json",
        "type": "object",
        "properties": { "field": { "$ref": "#/x-hidden" } },
        "x-hidden": {
            "$defs": { "outer": { "$dynamicAnchor": "tag", "type": "string" } },
            "$dynamicRef": "child.json#tag"
        },
        "$defs": {
            "child": { "$id": "child.json", "$dynamicAnchor": "tag", "type": "number" }
        }
    });
    for configured in [false, true] {
        let plan = inspect_schema(&schema, "string", configured);
        assert_eq!(plan["x-hidden"]["$defs"]["outer"]["type"], "***");
        let plan = inspect_schema(&schema, "number", configured);
        assert_eq!(plan["$defs"]["child"]["type"], "number");
        assert_eq!(plan["x-hidden"]["$dynamicRef"], "child.json#tag");
    }
}

#[test]
fn plan_schema_masks_unused_recursive_resource_types() {
    for (keyword, outer_anchor, inner_anchor, displayed_type) in [
        ("$recursiveRef", true, true, "***"),
        ("$ref", true, true, "string"),
        ("$recursiveRef", false, true, "string"),
        ("$recursiveRef", true, false, "string"),
    ] {
        let schema = json!({
            "$schema": "https://json-schema.org/draft/2019-09/schema",
            "$id": "https://example.invalid/root.json",
            "$recursiveAnchor": outer_anchor,
            "type": "object",
            "description": "string",
            "properties": { "field": { "$ref": "child.json#/$defs/use" } },
            "$defs": { "child": {
                "$id": "child.json",
                "$recursiveAnchor": inner_anchor,
                "type": "string",
                "$defs": { "use": { (keyword): "#" } }
            } }
        });
        for configured in [false, true] {
            let plan = inspect_schema(&schema, "string", configured);
            assert_eq!(plan["$defs"]["child"]["type"], displayed_type);
            assert_eq!(plan["description"], "***");
            assert_eq!(plan["$defs"]["child"]["$defs"]["use"][keyword], "#");
        }
    }
}

#[test]
fn plan_schema_uses_validator_scope_across_drafts() {
    let mut schema = json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "https://example.invalid/root.json",
        "type": "object",
        "properties": { "field": { "$ref": "middle.json#/$defs/use" } },
        "$defs": {
            "middle": {
                "$id": "middle.json",
                "$schema": "https://json-schema.org/draft/2019-09/schema",
                "$recursiveAnchor": true,
                "type": "array",
                "$defs": { "use": {
                    "$schema": "https://json-schema.org/draft/2020-12/schema",
                    "$dynamicRef": "delegate.json#tag"
                } }
            },
            "delegate": { "$id": "delegate.json", "$dynamicAnchor": "tag", "$ref": "inner.json#/$defs/use" },
            "inner": {
                "$id": "inner.json",
                "$schema": "https://json-schema.org/draft/2019-09/schema",
                "$recursiveAnchor": true,
                "type": "string",
                "$defs": { "use": { "$recursiveRef": "#" } }
            }
        }
    });
    for (keyword, inner_type, middle_type) in
        [("$dynamicRef", "string", "***"), ("$ref", "***", "array")]
    {
        schema["$defs"]["middle"]["$defs"]["use"] = json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            (keyword): "delegate.json#tag"
        });
        for configured in [false, true] {
            let plan = inspect_schema(&schema, "string", configured);
            assert_eq!(plan["$defs"]["inner"]["type"], inner_type, "{keyword}");
            let plan = inspect_schema(&schema, "array", configured);
            assert_eq!(plan["$defs"]["middle"]["type"], middle_type, "{keyword}");
        }
    }
}

#[test]
fn plan_schema_skips_empty_static_and_dynamic_references() {
    for keyword in ["$ref", "$dynamicRef"] {
        for (reference, expected_type) in [("", "***"), ("#", "string")] {
            let schema = json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "$id": "https://example.invalid/root.json",
                "type": "object",
                "properties": { "field": { "$ref": "child.json#/$defs/use" } },
                "$defs": { "child": {
                    "$id": "child.json",
                    "type": "string",
                    "$defs": { "use": { (keyword): reference } }
                } }
            });
            for configured in [false, true] {
                let plan = inspect_schema(&schema, "string", configured);
                assert_eq!(
                    plan["$defs"]["child"]["type"], expected_type,
                    "{keyword} {reference:?}"
                );
            }
        }
    }
}

#[test]
fn plan_schema_rewrites_draft_four_resource_ids() {
    let schema = json!({
        "$schema": "http://json-schema.org/draft-04/schema#",
        "id": "https://example.invalid/schema/root.json",
        "type": "object",
        "properties": { "field": { "$ref": "child.json#/definitions/x-%73ample-credential" } },
        "definitions": { "child": {
            "id": "child.json",
            "definitions": {
                "x-***": { "type": "boolean" },
                "x-sample-credential": { "type": "string" }
            }
        } }
    });
    for configured in [false, true] {
        let plan = inspect_schema(&schema, "sample-credential", configured);
        assert_eq!(
            plan["properties"]["field"]["$ref"],
            "child.json#/definitions/x-***%232"
        );
        assert_eq!(
            plan["definitions"]["child"]["definitions"]["x-***#2"]["type"],
            "string"
        );
    }
}
