use super::super::schema::schema_reference_registry;
use super::scope_index::schema_object_paths;
use super::*;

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
                    "API_TOKEN": LITERAL,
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

    let value = spec
        .to_plan_display_value_with(&secrets, &declared)
        .expect("serializes");
    let output = serde_json::to_string_pretty(&value).expect("serializes");

    // `assert!` with fixed messages throughout, so a failure never prints a canary.
    // The whole-output check also covers the handle prefix and the description.
    assert!(
        !output.contains(LITERAL) && !output.contains(SECRET),
        "orno plan output leaks a bash_env.set or description credential"
    );
    let set = &value["agents"]["a"]["policy"]["bash_env"]["set"];
    assert!(
        set["API_TOKEN"] == json!("***") && set["API_KEY"]["$secret"] == json!("TOKEN"),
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
                "bash_env": { "set": { "API_TOKEN": literal } },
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

    let value = spec
        .to_plan_display_value_with(&secrets, &declared)
        .expect("serializes");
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
