//! Output schemas composed in a script.

use super::*;

#[test]
fn composes_a_valid_output_schema() {
    let js = format!(
        r#"import {{ schema as s }} from "orno";
            const base = {AGENT};
            export function plan() {{
              return {{
                {BUDGET},
                agents: {{
                  review: {{
                    ...base,
                    policy: {{ ...base.policy, max_tool_calls: 1 }},
                    output_schema: s.object({{
                      findings: s.array(s.object({{
                        message: s.string(),
                        line: s.integer(),
                        confidence: s.optional(s.number())
                      }})),
                      verdict: s.enum(["ok", "block"]),
                      verified: s.boolean(),
                      metadata: s.optional({{ type: ["object", "null"] }}),
                      missing: s.null(),
                      ["__proto__"]: s.optional(s.string())
                    }})
                  }}
                }}
              }};
            }}"#
    );
    let value = plan_json(&js).expect("plans");
    let spec = PipelineSpec::from_plan_value(value, &[]).expect("valid spec");
    assert_eq!(
        spec.agents["review"].output_schema,
        Some(json!({
            "type": "object",
            "properties": {
                "findings": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "message": { "type": "string" },
                            "line": { "type": "integer" },
                            "confidence": { "type": "number" }
                        },
                        "required": ["message", "line"],
                        "additionalProperties": false
                    }
                },
                "verdict": { "type": "string", "enum": ["ok", "block"] },
                "verified": { "type": "boolean" },
                "metadata": { "type": ["object", "null"] },
                "missing": { "type": "null" },
                "__proto__": { "type": "string" }
            },
            "required": ["findings", "verdict", "verified", "missing"],
            "additionalProperties": false
        }))
    );
}

#[rstest]
#[case::invalid_shape("s.object([])", "schema.object")]
#[case::invalid_property("s.object({ findings: 'string' })", "findings")]
#[case::optional_item("s.array(s.optional(s.string()))", "object fields")]
#[case::optional_twice("s.optional(s.optional(s.string()))", "object fields")]
#[case::empty_enum("s.enum([])", "non-empty")]
#[case::non_string_enum("s.enum(['ok', 1])", "strings")]
#[case::sparse_enum("s.enum(['ok', , 'block'])", "strings")]
#[case::duplicate_enum("s.enum(['ok', 'ok'])", "unique")]
fn rejects_invalid_builder_arguments(#[case] expression: &str, #[case] expected: &str) {
    let js = format!(
        "import {{ schema as s }} from \"orno\";\n\
         export function plan() {{ return {expression}; }}"
    );
    let Err(ScriptError::Exception { message, .. }) = plan_json(&js) else {
        panic!("expected a JS exception");
    };
    assert!(message.contains(expected), "{message}");
}
