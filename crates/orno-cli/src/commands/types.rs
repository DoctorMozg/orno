use anyhow::Result;

/// Declarations for everything a pipeline script can reach: the `orno`
/// module, the `ctx` of `run()` and the shape `plan()` returns.
pub(super) const ORNO_D_TS: &str = include_str!("../orno.d.ts");

pub fn run() -> Result<()> {
    print!("{ORNO_D_TS}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use serde_json::Value;

    use super::*;

    /// Every key under a `properties` object, at any depth.
    fn property_names(schema: &Value, out: &mut BTreeSet<String>) {
        match schema {
            Value::Object(map) => {
                if let Some(Value::Object(props)) = map.get("properties") {
                    out.extend(props.keys().cloned());
                }
                map.values().for_each(|v| property_names(v, out));
            },
            Value::Array(items) => items.iter().for_each(|v| property_names(v, out)),
            _ => {},
        }
    }

    fn declared_words(text: &str) -> BTreeSet<&str> {
        text.split(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$'))
            .filter(|word| !word.is_empty())
            .collect()
    }

    #[test]
    fn every_spec_property_is_declared() {
        let schema: Value = serde_json::from_str(
            &orno_core::pipeline_json_schema_string().expect("schema serializes"),
        )
        .expect("schema is JSON");
        let mut names = BTreeSet::new();
        property_names(&schema, &mut names);
        assert!(names.contains("max_agent_calls"), "walker found no fields");

        let declared = declared_words(ORNO_D_TS);
        let missing: Vec<_> = names
            .iter()
            .filter(|n| !declared.contains(n.as_str()))
            .collect();
        assert!(
            missing.is_empty(),
            "orno.d.ts lacks PipelineSpec properties: {missing:?}"
        );
    }

    #[test]
    fn every_tool_denial_code_is_declared() {
        for code in orno_core::events::ToolDenialCode::ALL {
            let name = serde_json::to_string(&code).expect("code serializes");
            assert!(
                ORNO_D_TS.contains(&format!("| {name}")),
                "orno.d.ts lacks ToolDenialCode {name}"
            );
        }
    }
}
