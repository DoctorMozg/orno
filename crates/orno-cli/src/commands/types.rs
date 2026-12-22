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

    fn declarations() -> String {
        let mut rest = ORNO_D_TS;
        let mut source = String::new();
        while let Some((before, comment)) = rest.split_once("/*") {
            source.push_str(before);
            rest = comment.split_once("*/").expect("closed comment").1;
        }
        source.push_str(rest);
        source
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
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

        let declarations = declarations();
        let declared = declared_words(&declarations);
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
        let declarations = declarations();
        let (_, alias) = declarations.split_once("type ToolDenialCode = ").unwrap();
        let (members, _) = alias.split_once(';').unwrap();
        for code in orno_core::events::ToolDenialCode::ALL {
            let name = serde_json::to_string(&code).expect("code serializes");
            assert!(
                members.split('|').any(|value| value.trim() == name),
                "orno.d.ts lacks ToolDenialCode {name}"
            );
        }
    }

    fn failure_declarations(declarations: &str) -> (&str, &str) {
        let (_, tail) = declarations
            .split_once("type NodeFailureDetails = ")
            .unwrap();
        let (details, tail) = tail.split_once("\n);").unwrap();
        let (_, error) = tail
            .split_once("interface OrnoError extends Error {")
            .unwrap();
        let (error, _) = error.split_once("\n}").unwrap();
        (details, error)
    }

    #[test]
    fn call_errors_declare_every_node_failure() {
        let schema: Value =
            serde_json::from_str(&orno_core::events_json_schema_string().unwrap()).unwrap();
        let variants = schema["$defs"]["NodeFailure"]["oneOf"].as_array().unwrap();
        let declarations = declarations();
        let (details, error) = failure_declarations(&declarations);
        assert!(
            error
                .lines()
                .any(|line| line.trim() == r#"kind: NodeFailureDetails["kind"];"#)
        );
        assert!(
            error
                .lines()
                .any(|line| line.trim() == "node_id?: string | undefined;")
        );
        assert_eq!(details.matches("| {").count(), variants.len());
        for variant in variants {
            let properties = variant["properties"].as_object().unwrap();
            let kind = &properties["kind"]["const"];
            let tag = format!("readonly kind: {kind};");
            let branch = details
                .split("| {")
                .find(|branch| branch.lines().any(|line| line.trim() == tag))
                .unwrap_or_else(|| panic!("NodeFailureDetails lacks {kind}"));
            let required = variant["required"].as_array().unwrap();
            let expected: BTreeSet<_> = properties
                .keys()
                .map(|key| {
                    if required.iter().any(|value| value.as_str() == Some(key)) {
                        key.clone()
                    } else {
                        format!("{key}?")
                    }
                })
                .collect();
            let actual: BTreeSet<_> = branch
                .lines()
                .filter_map(|line| {
                    line.trim()
                        .strip_prefix("readonly ")?
                        .split_once(':')
                        .map(|(field, _)| field.to_owned())
                })
                .collect();
            assert_eq!(actual, expected, "NodeFailureDetails fields for {kind}");
            for key in properties.keys().filter(|key| *key != "kind") {
                assert!(
                    error
                        .lines()
                        .any(|line| line.trim().starts_with(&format!("{key}?: "))),
                    "OrnoError lacks {key} from {kind}"
                );
            }
        }
    }
}
