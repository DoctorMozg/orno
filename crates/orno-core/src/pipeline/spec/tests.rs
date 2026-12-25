use serde_json::json;

use super::*;

fn policy() -> Value {
    json!({
        "max_iterations": 3, "max_total_tokens": 1000, "max_tool_calls": 0,
        "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false,
        "max_parse_retries": 0
    })
}

fn agent() -> Value {
    json!({ "model": "m", "provider": "openai", "policy": policy() })
}

fn minimal() -> Value {
    json!({ "budget": { "max_agent_calls": 2, "timeout_secs": 60 } })
}

fn parse(value: Value) -> Result<PipelineSpec, String> {
    PipelineSpec::from_plan_value(value, &["TOKEN".to_string()]).map_err(|e| e.to_string())
}

#[test]
fn minimal_spec_is_valid() {
    let spec = parse(minimal()).expect("valid");
    assert_eq!(spec.budget.max_agent_calls, 2);
    assert!(spec.agents.is_empty() && spec.commands.is_empty());
}

#[test]
fn middleware_is_absent_from_legacy_and_empty_canonical_plans() {
    for explicit in [false, true] {
        let mut input = minimal();
        input["agents"] = json!({ "worker": agent() });
        if explicit {
            input["middleware"] = json!({});
            input["agents"]["worker"]["middleware"] = json!({});
        }
        let spec = parse(input).expect("valid");
        assert!(spec.resolved_middleware("worker").unwrap().is_empty());
        let plan = spec.to_plan_value().unwrap();
        assert!(plan.get("middleware").is_none());
        assert!(plan["agents"]["worker"].get("middleware").is_none());
        assert_eq!(spec.to_plan_display_value().unwrap(), plan);
    }
}

#[test]
fn false_only_declarations_are_canonical_but_have_no_effective_display() {
    let mut input = minimal();
    input["middleware"] = json!({ "compression": false });
    input["agents"] = json!({ "worker": agent() });
    input["agents"]["worker"]["middleware"] = json!({ "pii": false });
    let spec = parse(input).unwrap();
    let display = spec.to_plan_display_value().unwrap();
    assert!(display.get("middleware").is_none());
    assert!(display["agents"]["worker"].get("middleware").is_none());
    let canonical = spec.to_plan_value().unwrap();
    assert_eq!(canonical["middleware"]["compression"], false);
    assert_eq!(canonical["agents"]["worker"]["middleware"]["pii"], false);
}

#[test]
fn middleware_inherits_replaces_and_disables_each_plugin() {
    let mut input = minimal();
    input["middleware"] = json!({
        "context_budget": { "window_tokens": 8192, "completion_reserve": 512, "tools": ["subagent.child"] },
        "compression": {}, "cache_telemetry": {}, "command_filter": false,
        "prompt_cache": { "ttl": "1h" }
    });
    let mut parent = agent();
    parent["allowed_tools"] = json!(["subagent.child"]);
    parent["policy"]["max_tool_calls"] = json!(1);
    parent["policy"]["max_subagent_depth"] = json!(1);
    parent["middleware"] = json!({
        "context_budget": { "window_tokens": 4096, "completion_reserve": 256 },
        "compression": false, "command_filter": {}, "prompt_cache": false
    });
    input["agents"] = json!({ "parent": parent, "child": agent() });
    let spec = parse(input).expect("valid");
    let parent = spec.resolved_middleware("parent").unwrap();
    let child = spec.resolved_middleware("child").unwrap();
    assert!(parent.command_filter.is_some() && child.command_filter.is_none());
    assert!(parent.compression.is_none() && child.compression.is_some());
    assert!(parent.cache_telemetry.is_some() && child.cache_telemetry.is_some());
    assert!(parent.prompt_cache.is_none());
    assert_eq!(
        child.prompt_cache.and_then(|cache| cache.ttl),
        Some(crate::middleware::cache::CacheTtl::OneHour)
    );
    assert!(spec.resolved_middleware("missing").is_none());
    let parent_budget = parent.context_budget.unwrap();
    assert_eq!(parent_budget.window_tokens, 4096);
    assert!(parent_budget.tools.is_none(), "replace the whole config");
    assert_eq!(child.context_budget.unwrap().window_tokens, 8192);
    assert_eq!(
        spec.to_plan_value().unwrap(),
        parse(spec.to_plan_value().unwrap())
            .unwrap()
            .to_plan_value()
            .unwrap(),
        "canonical plan retains all declarations needed for resolution"
    );
}

#[rstest::rstest]
#[case(json!({"unknown_plugin": {}}), "middleware")]
#[case(json!({"cache_telemetry": true}), "middleware.cache_telemetry")]
#[case(json!({"compression": null}), "middleware.compression")]
#[case(json!({"prompt_cache": {"ttl": "2h"}}), "middleware.prompt_cache")]
#[case(json!({"prompt_cache": {"ttl": null}}), "middleware.prompt_cache")]
#[case(json!({"command_filter": {"unknown_option": true}}), "middleware.command_filter")]
#[case(json!({"context_budget": {"window_tokens": 1024, "completion_reserve": 0}}), "completion_reserve")]
#[case(json!({"context_budget": {"window_tokens": 1024, "completion_reserve": 1024}}), "completion_reserve")]
#[case(json!({"context_budget": {"window_tokens": 1024, "completion_reserve": 1, "tools": ["Read"]}}), "tools")]
#[case(json!({"pii": {"fields": [{"id": "field", "pointer": "bad/path", "action": "redact"}]}}), "pointer")]
#[case(json!({"pii": {"fields": [{"id": "field", "pointer": "/bad~2path", "action": "block"}]}}), "pointer")]
#[case(json!({"pii": {"recognizers": [{"id": "rule", "kind": "regex", "pattern": "(raw-secret-canary", "action": "redact"}]}}), "pattern")]
#[case(json!({"pii": {"recognizers": [{"id": "rule", "kind": "regex", "pattern": "raw-secret-canary|", "action": "block"}]}}), "pattern")]
#[case(json!({"pii": {"recognizers": [{"id": "rule", "kind": "regex", "pattern": "raw-secret-canary".repeat(40), "action": "redact"}]}}), "middleware.pii")]
#[case(json!({"pii": {"recognizers": [{"id": "rule", "kind": "email", "pattern": "raw-secret-canary", "action": "redact"}]}}), "recognizers")]
#[case(json!({"pii": {"recognizers": [{"id": "rule", "kind": "email", "action": "allow"}]}}), "recognizers")]
#[case(json!({"pii": {"fields": vec![json!({"id": "field", "pointer": "/field", "action": "redact"}); 65]}}), "fields")]
#[case(json!({"pii": {"fields": [{"id": "dup", "pointer": "/x", "action": "redact"}], "recognizers": [{"id": "dup", "kind": "email", "action": "block"}]}}), "id")]
fn middleware_rejects_invalid_declarations(#[case] middleware: Value, #[case] path: &str) {
    for scope in ["pipeline", "agent"] {
        let mut input = minimal();
        input["agents"] = json!({ "worker": agent() });
        if scope == "pipeline" {
            input["middleware"] = middleware.clone();
        } else {
            input["agents"]["worker"]["middleware"] = middleware.clone();
        }
        let error = parse(input).unwrap_err();
        assert!(error.contains(path), "{scope}: {error}");
        assert!(!error.contains("raw-secret-canary"), "{scope}: {error}");
    }
}

#[test]
fn middleware_tool_selection_accepts_concrete_tools_from_declared_mcp_wildcards() {
    let mut worker = agent();
    worker["allowed_tools"] = json!(["mcp.repo.*"]);
    worker["policy"]["max_tool_calls"] = json!(1);
    worker["policy"]["allow_network"] = json!(true);
    worker["policy"]["allow_mutations"] = json!(true);
    worker["middleware"] = json!({
        "context_budget": { "window_tokens": 4096, "completion_reserve": 128, "tools": ["mcp.repo.lookup.item"] }
    });
    let mut input = minimal();
    input["agents"] = json!({ "worker": worker });
    input["mcp_servers"] = json!({ "repo": { "transport": "stdio", "command": ["repo"] } });
    let mut spec = parse(input.clone()).unwrap();
    assert_eq!(
        spec.to_plan_display_value().unwrap()["agents"]["worker"]["middleware"]["context_budget"]["tools"],
        json!(["mcp.repo.lookup.item"])
    );
    let allowed_mcp_tools = BTreeMap::from([("repo".into(), vec!["lookup.item".into()])]);
    crate::pipeline::expand_agent_wildcards(&mut spec.agents, &allowed_mcp_tools);
    assert_eq!(
        spec.agents["worker"].allowed_tools,
        ["mcp.repo.lookup.item"]
    );
    for name in [
        "mcp.repo_other.lookup",
        "mcp.repo..lookup",
        "mcp.repo.lookup.*",
    ] {
        input["agents"]["worker"]["middleware"]["context_budget"]["tools"] = json!([name]);
        assert!(parse(input.clone()).unwrap_err().contains("tools[0]"));
    }
    input["agents"]["worker"]["allowed_tools"] = json!(["mcp.repo.lookup.*"]);
    input["agents"]["worker"]["middleware"]["context_budget"]["tools"] =
        json!(["mcp.repo.lookup.item"]);
    let error = parse(input).unwrap_err();
    assert!(error.contains("is not a valid mcp tool reference"));
    assert!(error.contains("tools[0]"));
}

#[rstest::rstest]
#[case(json!({"context_budget": {"window_tokens": 4_294_967_296_u64, "completion_reserve": 1}}))]
#[case(json!({"context_budget": {"window_tokens": 4096, "completion_reserve": 4_294_967_296_u64}}))]
#[case(json!({"pii": {"fields": [{"id": "invalid id", "pointer": "/x", "action": "redact"}]}}))]
#[case(json!({"pii": {"fields": [{"id": "valid-until-newline\n", "pointer": "/x", "action": "redact"}]}}))]
#[case(json!({"pii": {"recognizers": [{"id": "invalid id", "kind": "email", "action": "redact"}]}}))]
#[case(json!({"pii": {"recognizers": [{"id": "invalid id", "kind": "luhn", "action": "redact"}]}}))]
#[case(json!({"pii": {"recognizers": [{"id": "invalid id", "kind": "regex", "pattern": "abc", "action": "redact"}]}}))]
fn published_schema_rejects_invalid_middleware_limits_and_ids(#[case] middleware: Value) {
    let schema: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../schemas/pipeline.schema.json"
    )))
    .unwrap();
    let validator = jsonschema::validator_for(&schema).unwrap();
    let mut input = minimal();
    input["middleware"] = json!({
        "context_budget": { "window_tokens": u32::MAX, "completion_reserve": u32::MAX - 1 },
        "pii": { "fields": [{ "id": "a_z-9", "pointer": "/x", "action": "redact" }] }
    });
    assert!(validator.is_valid(&input));
    input["middleware"] = middleware;
    assert!(!validator.is_valid(&input));
}

#[test]
fn published_privacy_limits_document_runtime_utf8_byte_bounds() {
    let schema: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../schemas/pipeline.schema.json"
    )))
    .unwrap();
    let pointer = &schema["$defs"]["FieldRule"]["properties"]["pointer"];
    assert!(
        pointer["description"]
            .as_str()
            .unwrap()
            .contains("1024 UTF-8 bytes")
    );
    let regex = schema["$defs"]["Recognizer"]["oneOf"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|variant| variant["properties"].get("pattern"))
        .unwrap();
    assert!(
        regex["description"]
            .as_str()
            .unwrap()
            .contains("512 UTF-8 bytes")
    );

    let mut input = minimal();
    input["middleware"] = json!({ "pii": {
        "fields": [{ "id": "field", "pointer": format!("/a{}", "é".repeat(511)), "action": "redact" }],
        "recognizers": [{ "id": "regex", "kind": "regex", "pattern": "é".repeat(256), "action": "redact" }]
    } });
    let validator = jsonschema::validator_for(&schema).unwrap();
    assert!(validator.is_valid(&input));
    assert!(parse(input.clone()).is_ok());

    let mut oversized_pointer = input.clone();
    oversized_pointer["middleware"]["pii"]["fields"][0]["pointer"] =
        json!(format!("/{}", "é".repeat(512)));
    assert!(validator.is_valid(&oversized_pointer));
    assert!(parse(oversized_pointer).unwrap_err().contains("pointer"));

    input["middleware"]["pii"]["recognizers"][0]["pattern"] =
        json!(format!("{}a", "é".repeat(256)));
    assert!(validator.is_valid(&input));
    assert!(
        parse(input)
            .unwrap_err()
            .contains("pattern has an invalid length")
    );
}

#[test]
fn effort_is_canonicalized_in_the_plan() {
    for (input, canonical) in [
        ("none", "NONE"),
        ("low", "LOW"),
        ("Medium", "MEDIUM"),
        ("HiGh", "HIGH"),
        ("xhigh", "XHIGH"),
        ("MAX", "MAX"),
    ] {
        let mut value = minimal();
        value["agents"] = json!({ "a": agent() });
        value["agents"]["a"]["effort"] = json!(input);
        let plan = parse(value).unwrap().to_plan_value().unwrap();
        assert_eq!(plan["agents"]["a"]["effort"], canonical);
    }
}

#[test]
fn invalid_effort_reports_the_field_path() {
    let mut value = minimal();
    value["agents"] = json!({ "a": agent() });
    value["agents"]["a"]["effort"] = json!("heavy");
    assert!(parse(value).unwrap_err().contains("agents.a.effort"));
}

#[test]
fn explicit_effort_conflicts_with_a_model_effort_suffix() {
    for (provider, model) in [
        ("openai", "gpt-5-high"),
        ("anthropic", "claude-sonnet-4-6-low"),
        ("openrouter", "openai/gpt-5-medium"),
    ] {
        let mut value = minimal();
        value["agents"] = json!({ "a": agent() });
        value["agents"]["a"]["provider"] = json!(provider);
        value["agents"]["a"]["model"] = json!(model);
        let plan = parse(value.clone()).unwrap().to_plan_value().unwrap();
        assert!(plan["agents"]["a"].get("effort").is_none());

        value["agents"]["a"]["effort"] = json!("LOW");
        assert!(parse(value).unwrap_err().contains("model effort suffix"));
    }
}

#[test]
fn explicit_effort_accepts_literal_model_suffixes() {
    for (provider, model) in [("ollama", "my-model-high"), ("openai", "deepseek-r1-zero")] {
        let mut value = minimal();
        value["agents"] = json!({ "a": agent() });
        value["agents"]["a"]["provider"] = json!(provider);
        value["agents"]["a"]["model"] = json!(model);
        value["agents"]["a"]["effort"] = json!("LOW");
        assert_eq!(parse(value).unwrap().agents["a"].model, model);
    }
}

#[test]
fn secret_handle_round_trips_through_the_spec() {
    let mut value = minimal();
    value["commands"] = json!({
        "run": { "argv": ["tool"], "env": { "API": { "$secret": "TOKEN" } } }
    });
    let spec = parse(value).expect("valid");
    assert_eq!(spec.commands["run"].env["API"].secret_name(), Some("TOKEN"));
    let out = spec.to_plan_value().expect("serializes");
    assert_eq!(
        out["commands"]["run"]["env"]["API"],
        json!({ "$secret": "TOKEN" })
    );
}

#[test]
fn resolving_secrets_replaces_references_and_leaves_literal_braces_alone() {
    let mut value = minimal();
    let mut cfg = agent();
    cfg["system"] = json!("literal {{ secrets.TOKEN }} stays");
    cfg["headers"] = json!({ "x-key": { "$secret": "TOKEN" } });
    value["agents"] = json!({ "a": cfg });
    value["commands"] = json!({
        "run": { "argv": ["echo", "{{ x }}"], "env": { "K": { "$secret": "TOKEN" } } }
    });
    let spec = parse(value).expect("valid");

    let resolved = spec
        .resolve_secrets(&BTreeMap::from([("TOKEN".into(), "s3cret".into())]))
        .expect("resolves");

    assert_eq!(
        resolved.agents["a"].headers["x-key"].expose().unwrap(),
        "s3cret"
    );
    assert_eq!(
        resolved.commands["run"].env["K"].expose().unwrap(),
        "s3cret"
    );
    assert_eq!(resolved.commands["run"].argv, ["echo", "{{ x }}"]);
    assert_eq!(
        resolved.agents["a"].system.as_deref(),
        Some("literal {{ secrets.TOKEN }} stays")
    );
}

#[test]
fn resolving_a_secret_without_a_value_names_it() {
    let mut value = minimal();
    value["commands"] = json!({ "run": { "argv": ["t"], "env": { "A": { "$secret": "TOKEN" } } } });
    let spec = parse(value).expect("valid");

    let err = spec
        .resolve_secrets(&BTreeMap::new())
        .expect_err("no value for TOKEN")
        .to_string();

    assert!(err.contains("`TOKEN`") && err.contains("no value"), "{err}");
}

#[test]
fn handle_is_accepted_in_every_secret_spot() {
    let mut value = minimal();
    let mut cfg = agent();
    cfg["headers"] = json!({ "x-api-key": { "$secret": "TOKEN" } });
    value["agents"] = json!({ "a": cfg });
    value["mcp_servers"] = json!({
        "s": { "transport": "http", "url": "https://mcp.example",
               "headers": { "X": { "$secret": "TOKEN" } },
               "auth": { "kind": "bearer", "token": { "$secret": "TOKEN" } } },
        "t": { "transport": "stdio", "command": ["srv"],
               "env": { "K": { "$secret": "TOKEN" } } },
        "u": { "transport": "http", "url": "https://mcp2.example",
               "auth": { "kind": "basic", "user": "bob", "password": { "$secret": "TOKEN" } } }
    });
    parse(value).expect("handles are valid in every spot");
}

#[rstest::rstest]
#[case::system_prompt("agents.a.system", "agents.a.system")]
#[case::argv("commands.run.argv.0", "commands.run.argv")]
// The transport `oneOf` reports the whole server entry, not the url field.
#[case::mcp_url("mcp_servers.s.url", "mcp_servers.s")]
fn handle_outside_a_secret_spot_is_rejected(#[case] path: &str, #[case] reported: &str) {
    let mut value = minimal();
    let mut cfg = agent();
    cfg["system"] = json!("x");
    value["agents"] = json!({ "a": cfg });
    value["commands"] = json!({ "run": { "argv": ["tool"] } });
    value["mcp_servers"] = json!({ "s": { "transport": "http", "url": "https://mcp.example" } });
    let mut pointer = String::new();
    for segment in path.split('.') {
        pointer.push('/');
        pointer.push_str(segment);
    }
    *value.pointer_mut(&pointer).expect("path exists") = json!({ "$secret": "TOKEN" });
    let err = parse(value).expect_err("handle must be rejected");
    assert!(
        err.contains(reported) && err.contains("secret handles go in"),
        "{err}"
    );
}

#[test]
fn undeclared_secret_is_rejected_with_its_path() {
    let mut value = minimal();
    value["commands"] = json!({ "run": { "argv": ["t"], "env": { "A": { "$secret": "OTHER" } } } });
    let err = parse(value).expect_err("undeclared secret");
    assert!(
        err.contains("commands.run.env.A") && err.contains("`OTHER`"),
        "{err}"
    );
}

#[test]
fn braces_in_a_secret_spot_are_literal_text() {
    let mut value = minimal();
    value["commands"] = json!({ "run": { "argv": ["t"], "env": { "A": "{{ secrets.TOKEN }}" } } });
    let spec = parse(value).expect("no template layer reads it");
    assert_eq!(
        spec.commands["run"].env["A"].literal(),
        Some("{{ secrets.TOKEN }}")
    );
}

#[test]
fn malformed_handle_is_rejected() {
    let mut value = minimal();
    value["commands"] = json!({
        "run": { "argv": ["t"], "env": { "A": { "$secret": "TOKEN", "extra": 1 } } }
    });
    let err = parse(value).expect_err("extra key");
    assert!(err.contains("commands.run.env.A"), "{err}");
}

#[rstest::rstest]
#[case::missing_budget(json!({}), "budget")]
#[case::missing_required(json!({"budget": {"max_agent_calls": 1}}), "timeout_secs")]
#[case::unknown_top_level(
    { let mut v = minimal(); v["nodes"] = json!([]); v },
    "nodes"
)]
#[case::wrong_type(
    json!({"budget": {"max_agent_calls": "two", "timeout_secs": 1}}),
    "budget.max_agent_calls"
)]
fn shape_errors_name_the_field(#[case] value: Value, #[case] needle: &str) {
    let err = parse(value).expect_err("shape error");
    assert!(err.contains(needle), "{err}");
}

#[test]
fn nested_shape_error_carries_the_full_path() {
    let mut value = minimal();
    let mut cfg = agent();
    cfg["policy"]["max_iterations"] = json!("many");
    value["agents"] = json!({ "triage": cfg });
    let err = parse(value).expect_err("wrong type");
    assert!(err.contains("agents.triage.policy.max_iterations"), "{err}");
}

#[rstest::rstest]
#[case::zero_agent_calls(json!({"max_agent_calls": 0, "timeout_secs": 1}), "max_agent_calls")]
#[case::zero_timeout(json!({"max_agent_calls": 1, "timeout_secs": 0}), "timeout_secs")]
#[case::zero_cmd_calls(
    json!({"max_agent_calls": 1, "timeout_secs": 1, "max_cmd_calls": 0}),
    "max_cmd_calls"
)]
#[case::zero_tokens(
    json!({"max_agent_calls": 1, "timeout_secs": 1, "max_total_tokens": 0}),
    "max_total_tokens"
)]
#[case::negative_cost(
    json!({"max_agent_calls": 1, "timeout_secs": 1, "max_cost_usd": -1.0}),
    "max_cost_usd"
)]
fn bad_budget_is_rejected(#[case] budget: Value, #[case] field: &str) {
    let err = parse(json!({ "budget": budget })).expect_err("bad budget");
    assert!(err.contains(&format!("budget.{field}")), "{err}");
}

#[test]
fn run_cost_cap_requires_a_price_on_every_agent() {
    let mut value = minimal();
    value["budget"]["max_cost_usd"] = json!(5.0);
    value["agents"] = json!({ "a": agent() });
    let err = parse(value.clone()).expect_err("unpriced agent");
    assert!(err.contains("agents.a") && err.contains("price"), "{err}");

    value["agents"]["a"]["price"] =
        json!({ "input_usd_per_mtok": 1.0, "output_usd_per_mtok": 2.0 });
    parse(value).expect("priced agent satisfies the cap");
}

#[rstest::rstest]
#[case::empty_argv(json!({"argv": []}), "argv must not be empty")]
#[case::empty_program(json!({"argv": [""]}), "argv[0]")]
#[case::zero_timeout(json!({"argv": ["t"], "timeout_secs": 0}), "timeout_secs")]
#[case::bad_env_name(json!({"argv": ["t"], "env": {"A=B": "x"}}), "not a valid variable name")]
fn bad_command_is_rejected(#[case] cmd: Value, #[case] needle: &str) {
    let mut value = minimal();
    value["commands"] = json!({ "run": cmd });
    let err = parse(value).expect_err("bad command");
    assert!(
        err.contains("commands.run") && err.contains(needle),
        "{err}"
    );
}

fn with_git(git: Value) -> Value {
    let mut value = minimal();
    value["git"] = git;
    value
}

#[test]
fn git_block_is_accepted_and_kept() {
    let spec = parse(with_git(
        json!({"repo": ".", "max_worktrees": 4, "merge_into": ["orno/*"]}),
    ))
    .expect("valid");
    let git = spec.git.expect("git block");
    assert_eq!(git.max_worktrees, 4);
    assert_eq!(git.merge_into, ["orno/*"]);
}

#[test]
fn git_block_defaults_to_no_merge_targets() {
    let spec = parse(with_git(json!({"repo": "r", "max_worktrees": 1}))).expect("valid");
    assert!(spec.git.expect("git block").merge_into.is_empty());
}

#[test]
fn spec_without_git_is_valid_and_prints_no_git_key() {
    let spec = parse(minimal()).expect("valid");
    assert!(spec.git.is_none());
    assert!(
        spec.to_plan_value()
            .expect("serializes")
            .get("git")
            .is_none()
    );
}

#[rstest::rstest]
#[case::missing_max(json!({"repo": "."}), "git")]
#[case::missing_repo(json!({"max_worktrees": 1}), "git")]
#[case::unknown_field(json!({"repo": ".", "max_worktrees": 1, "branch": "x"}), "branch")]
#[case::zero_max(json!({"repo": ".", "max_worktrees": 0}), "git.max_worktrees")]
#[case::empty_repo(json!({"repo": "", "max_worktrees": 1}), "git.repo")]
#[case::absolute_repo(json!({"repo": "/srv/x", "max_worktrees": 1}), "/srv/x")]
#[case::bad_glob(
    json!({"repo": ".", "max_worktrees": 1, "merge_into": ["ok/*", "bad/[x"]}),
    "bad/[x"
)]
fn bad_git_block_is_rejected(#[case] git: Value, #[case] needle: &str) {
    let err = parse(with_git(git)).expect_err("bad git block");
    assert!(err.contains("git") && err.contains(needle), "{err}");
}

#[rstest::rstest]
#[case::worktree("worktree")]
#[case::merge("merge")]
fn a_command_named_like_a_git_call_clashes_only_under_git(#[case] name: &str) {
    let mut value = with_git(json!({"repo": ".", "max_worktrees": 1}));
    value["commands"] = json!({ name: {"argv": ["t"]} });
    let err = parse(value.clone()).expect_err("reserved name");
    assert!(
        err.contains(&format!("`{name}` names `ctx.{name}`")),
        "{err}"
    );

    value.as_object_mut().expect("object").remove("git");
    parse(value).expect("without git the name is free");
}

#[test]
fn semantic_checks_apply_to_agents_and_mcp_servers() {
    let mut value = minimal();
    let mut cfg = agent();
    cfg["policy"]["max_iterations"] = json!(0);
    cfg["allowed_tools"] = json!(["mcp.ghost.tool", "subagent.nobody"]);
    value["agents"] = json!({ "a": cfg });
    value["mcp_servers"] = json!({
        "foo": { "transport": "stdio", "command": ["x"] },
        "foo_bar": { "transport": "stdio", "command": ["y"] }
    });
    let err = parse(value).expect_err("semantic errors");
    for needle in [
        "max_iterations must be > 0",
        "undeclared MCP server `ghost`",
        "undeclared agent `nobody`",
        "underscore-prefix",
    ] {
        assert!(err.contains(needle), "missing `{needle}` in {err}");
    }
}

#[test]
fn all_problems_are_reported_together() {
    let mut value = minimal();
    value["budget"] = json!({ "max_agent_calls": 0, "timeout_secs": 0 });
    value["commands"] = json!({ "run": { "argv": [] } });
    let err = parse(value).expect_err("several errors");
    assert!(
        err.starts_with("pipeline validation failed: 3 errors"),
        "{err}"
    );
}

/// An agent that lists `Bash` with the given confinement and sandbox.
fn bash_agent(roots: &[&str], domains: &[&str], sandbox: Option<Value>) -> Value {
    let mut cfg = agent();
    cfg["allowed_tools"] = json!(["Bash"]);
    cfg["policy"]["max_tool_calls"] = json!(5);
    cfg["policy"]["allow_mutations"] = json!(true);
    cfg["policy"]["allow_network"] = json!(true);
    cfg["policy"]["roots"] = json!(roots);
    cfg["policy"]["allowed_domains"] = json!(domains);
    if let Some(sandbox) = sandbox {
        cfg["policy"]["sandbox"] = sandbox;
    }
    json!({ "a": cfg })
}

fn with_agents(agents: Value) -> Value {
    let mut value = minimal();
    value["agents"] = agents;
    value
}

#[rstest::rstest]
#[case::sandbox_covers_roots(
    &["/work"], &[], Some(json!({ "rw": ["/work/out"], "network": false })), None
)]
#[case::sandbox_covers_domains(
    &[], &["api.test"], Some(json!({ "network": false })), None
)]
#[case::sandbox_covers_both(
    &["/work"], &["api.test"],
    Some(json!({ "ro": ["/etc/ssl"], "rw": ["/work"], "network": false })), None
)]
#[case::no_rw_is_inside_every_root(
    &["/work"], &[], Some(json!({ "ro": ["/opt"], "network": true })), None
)]
#[case::rw_outside_roots(
    &["/work"], &[], Some(json!({ "rw": ["/data"], "network": false })), Some("`roots`")
)]
#[case::rw_beside_roots_sharing_a_prefix(
    &["/work"], &[], Some(json!({ "rw": ["/workshop"], "network": false })), Some("`roots`")
)]
#[case::relative_rw_has_no_location_yet(
    &["/work"], &[], Some(json!({ "rw": ["out"], "network": false })), Some("`roots`")
)]
#[case::network_next_to_domains(
    &[], &["api.test"], Some(json!({ "network": true })), Some("`allowed_domains`")
)]
#[case::network_with_no_domains_is_fine(
    &[], &[], Some(json!({ "network": true })), None
)]
#[case::both_uncovered(
    &["/work"], &["api.test"], Some(json!({ "rw": ["/data"], "network": true })),
    Some("`allowed_domains` and `roots`")
)]
fn sandbox_replaces_unconfined_shell_only_where_it_confines(
    #[case] roots: &[&str],
    #[case] domains: &[&str],
    #[case] sandbox: Option<Value>,
    #[case] uncovered: Option<&str>,
) {
    let result = parse(with_agents(bash_agent(roots, domains, sandbox)));

    match (result, uncovered) {
        (Ok(_), None) => {},
        (Err(err), Some(what)) => {
            assert!(
                err.contains("`a`") && err.contains(what) && err.contains("unconfined_shell"),
                "{err}"
            );
            assert!(
                err.contains("`sandbox`"),
                "the hint should name the sandbox: {err}"
            );
        },
        (other, expected) => panic!("expected {expected:?}, got {other:?}"),
    }
}

#[test]
fn unconfined_shell_still_accepts_an_uncovered_sandbox() {
    let mut agents = bash_agent(&["/work"], &["api.test"], Some(json!({ "network": true })));
    agents["a"]["policy"]["unconfined_shell"] = json!(true);

    parse(with_agents(agents)).expect("the escape hatch is explicit");
}

#[test]
fn sandbox_needs_bash_to_apply_to() {
    let mut agents = bash_agent(&[], &[], Some(json!({ "network": false })));
    agents["a"]["allowed_tools"] = json!([]);

    let err = parse(with_agents(agents)).expect_err("dead config");

    assert!(
        err.contains("sets `sandbox` but does not list `Bash`"),
        "{err}"
    );
}

#[rstest::rstest]
#[case::parent_dir(json!({ "ro": ["/a/../b"], "network": false }), "`..`")]
#[case::root(json!({ "rw": ["/"], "network": false }), "file system root")]
#[case::empty(json!({ "rw": [""], "network": false }), "is empty")]
fn sandbox_paths_are_checked_for_commands_and_agents(
    #[case] sandbox: Value,
    #[case] expected: &str,
) {
    let mut value = with_agents(bash_agent(&[], &[], Some(sandbox.clone())));
    value["commands"] = json!({ "run": { "argv": ["t"], "sandbox": sandbox } });

    let err = parse(value).expect_err("unusable path");

    assert!(err.contains("commands.run.sandbox"), "{err}");
    assert!(err.contains("agent `a` sandbox"), "{err}");
    assert!(err.contains(expected), "{err}");
}

#[test]
fn relative_sandbox_paths_are_valid_for_a_command() {
    let mut value = minimal();
    value["commands"] = json!({
        "run": { "argv": ["t"], "sandbox": { "ro": ["src"], "rw": ["./out"], "network": false } }
    });

    parse(value).expect("they resolve against the pipeline directory at run start");
}

#[test]
fn sandbox_must_state_its_network_choice() {
    let mut value = minimal();
    value["commands"] = json!({ "run": { "argv": ["t"], "sandbox": { "rw": ["/w"] } } });

    let err = parse(value).expect_err("network is required");

    assert!(err.contains("commands.run.sandbox"), "{err}");
}

#[test]
fn sandbox_survives_the_plan_round_trip() {
    let mut value = minimal();
    value["commands"] = json!({
        "run": { "argv": ["t"], "sandbox": { "ro": ["/a"], "rw": ["/b"], "network": true } }
    });
    let spec = parse(value).expect("valid");

    let out = spec.to_plan_value().expect("serializes");

    assert_eq!(
        out["commands"]["run"]["sandbox"],
        json!({ "ro": ["/a"], "rw": ["/b"], "network": true })
    );
}

/// `Read` needs no sandbox, so the policy fields under test are the only ones that matter.
fn read_agent_with_roots(roots: Value) -> Value {
    let mut cfg = agent();
    cfg["allowed_tools"] = json!(["Read"]);
    cfg["policy"]["max_tool_calls"] = json!(5);
    cfg["policy"]["roots"] = roots;
    json!({ "a": cfg })
}

fn assert_reparses_identically(plan: &Value) {
    let again = parse(plan.clone()).expect("the canonical plan parses again");
    assert_eq!(&again.to_plan_value().expect("serializes"), plan);
}

#[rstest::rstest]
#[case::string_root(json!(["/work"]), json!(["/work"]))]
#[case::ro_root(
    json!(["/work", { "path": "/data", "mode": "ro" }]),
    json!(["/work", { "path": "/data", "mode": "ro" }])
)]
#[case::rw_object_root(
    json!([{ "path": "/work", "mode": "rw" }, "/srv"]),
    json!(["/work", "/srv"])
)]
fn root_entries_round_trip_through_the_plan(#[case] roots: Value, #[case] expected: Value) {
    let spec = parse(with_agents(read_agent_with_roots(roots))).expect("valid roots");

    let plan = spec.to_plan_value().expect("serializes");

    assert_eq!(plan["agents"]["a"]["policy"]["roots"], expected);
    assert_reparses_identically(&plan);
}

#[rstest::rstest]
#[case::omitted(None, None)]
#[case::all_defaults(Some(json!({})), None)]
#[case::explicit_defaults(Some(json!({ "hidden": false, "respect_ignore": true })), None)]
#[case::hidden(
    Some(json!({ "hidden": true })),
    Some(json!({ "hidden": true, "respect_ignore": true }))
)]
#[case::ignore_off(
    Some(json!({ "respect_ignore": false })),
    Some(json!({ "hidden": false, "respect_ignore": false }))
)]
fn search_policy_round_trips_through_the_plan(
    #[case] search: Option<Value>,
    #[case] expected: Option<Value>,
) {
    let mut agents = read_agent_with_roots(json!(["/work"]));
    if let Some(search) = search {
        agents["a"]["policy"]["search"] = search;
    }
    let spec = parse(with_agents(agents)).expect("valid search policy");

    let plan = spec.to_plan_value().expect("serializes");

    assert_eq!(
        plan["agents"]["a"]["policy"].get("search"),
        expected.as_ref()
    );
    assert_reparses_identically(&plan);
}

#[rstest::rstest]
#[case::omitted(None, None)]
#[case::empty(Some(json!({})), None)]
#[case::empty_parts(Some(json!({ "set": {}, "pass": [] })), None)]
#[case::pass_only(Some(json!({ "pass": ["HOME"] })), Some(json!({ "pass": ["HOME"] })))]
#[case::set_and_pass(
    Some(json!({ "set": { "MODE": "fast" }, "pass": ["HOME", "PATH"] })),
    Some(json!({ "set": { "MODE": "fast" }, "pass": ["HOME", "PATH"] }))
)]
fn bash_env_round_trips_through_the_plan(
    #[case] bash_env: Option<Value>,
    #[case] expected: Option<Value>,
) {
    let mut agents = bash_agent(&[], &[], None);
    if let Some(bash_env) = bash_env {
        agents["a"]["policy"]["bash_env"] = bash_env;
    }
    let spec = parse(with_agents(agents)).expect("valid bash_env");

    let plan = spec.to_plan_value().expect("serializes");

    assert_eq!(
        plan["agents"]["a"]["policy"].get("bash_env"),
        expected.as_ref()
    );
    assert_reparses_identically(&plan);
}

#[rstest::rstest]
#[case::omitted(json!({ "argv": ["lint"] }), None)]
#[case::default_effect(
    json!({ "argv": ["lint"], "tool": { "description": "Run the linter" } }),
    Some(json!({
        "description": "Run the linter", "effect": "mutations_and_network", "allow_args": false
    }))
)]
#[case::explicit_effect(
    json!({
        "argv": ["lint"], "sandbox": { "network": false },
        "tool": { "description": "Check", "effect": "read_only", "allow_args": true },
    }),
    Some(json!({ "description": "Check", "effect": "read_only", "allow_args": true }))
)]
fn command_tool_round_trips_through_the_plan(
    #[case] command: Value,
    #[case] expected: Option<Value>,
) {
    let mut value = minimal();
    value["commands"] = json!({ "run": command });
    let spec = parse(value).expect("valid command tool");

    let plan = spec.to_plan_value().expect("serializes");

    assert_eq!(plan["commands"]["run"].get("tool"), expected.as_ref());
    assert_reparses_identically(&plan);
}

// Credential canaries: assertions on them use `assert!` with fixed messages, never
// `assert_eq!`, and errors pass through `scrubbed`, so no failure prints a canary.
const BASH_ENV_LITERAL: &str = "bash-env-literal-canary-7f3k";
const BASH_ENV_SECRET: &str = "bash-env-secret-canary-9q2m";

fn bash_env_agents(set: Value) -> Value {
    let mut agents = bash_agent(&[], &[], None);
    agents["a"]["policy"]["bash_env"]["set"] = set;
    agents
}

fn scrubbed(err: &str) -> String {
    err.replace(BASH_ENV_LITERAL, "<literal>")
        .replace(BASH_ENV_SECRET, "<secret>")
}

fn parse_bash_env(set: Value) -> PipelineSpec {
    parse(with_agents(bash_env_agents(set)))
        .unwrap_or_else(|err| panic!("valid bash_env: {}", scrubbed(&err)))
}

#[test]
fn bash_env_set_accepts_a_declared_secret_handle() {
    let spec = parse_bash_env(json!({ "API_KEY": { "$secret": "TOKEN" } }));

    let plan = spec.to_plan_value().expect("serializes");

    assert_eq!(
        plan["agents"]["a"]["policy"]["bash_env"]["set"]["API_KEY"],
        json!({ "$secret": "TOKEN" })
    );
}

#[test]
fn bash_env_set_rejects_an_undeclared_secret_handle() {
    let err = parse(with_agents(bash_env_agents(
        json!({ "API_KEY": { "$secret": "OTHER" } }),
    )))
    .expect_err("OTHER is not declared");

    assert!(
        err.contains("agents.a.policy.bash_env.set.API_KEY") && err.contains("`OTHER`"),
        "{err}"
    );
}

#[test]
fn bash_env_set_secret_handle_is_resolved() {
    let spec = parse_bash_env(json!({ "API_KEY": { "$secret": "TOKEN" }, "MODE": "fast" }));

    let resolved = spec
        .resolve_secrets(&BTreeMap::from([(
            "TOKEN".to_string(),
            BASH_ENV_SECRET.to_string(),
        )]))
        .unwrap_or_else(|err| panic!("TOKEN has a value: {}", scrubbed(&err.to_string())));

    let plan = resolved.to_plan_value().expect("serializes");
    let set = &plan["agents"]["a"]["policy"]["bash_env"]["set"];
    assert!(
        set["API_KEY"] == json!(BASH_ENV_SECRET),
        "the handle must resolve to the secret value"
    );
    assert_eq!(set["MODE"], json!("fast"));
}

#[test]
fn bash_env_set_secret_without_a_value_is_named() {
    let spec = parse_bash_env(json!({ "API_KEY": { "$secret": "TOKEN" } }));

    let err = spec
        .resolve_secrets(&BTreeMap::new())
        .expect_err("no value for TOKEN")
        .to_string();

    assert!(err.contains("`TOKEN`"), "{err}");
}

#[test]
fn bash_env_set_literal_feeds_literal_credentials() {
    let spec =
        parse_bash_env(json!({ "MODE": BASH_ENV_LITERAL, "API_KEY": { "$secret": "TOKEN" } }));

    let credentials = spec.literal_credentials();

    assert!(
        credentials
            .get("agents.a.policy.bash_env.set.MODE")
            .map(String::as_str)
            == Some(BASH_ENV_LITERAL),
        "the literal `bash_env.set` value must be a credential under its path"
    );
    assert!(
        !credentials.contains_key("agents.a.policy.bash_env.set.API_KEY"),
        "a handle contributes no literal"
    );
}

#[test]
fn bash_env_set_literal_is_masked_in_the_plan_display() {
    let spec =
        parse_bash_env(json!({ "MODE": BASH_ENV_LITERAL, "API_KEY": { "$secret": "TOKEN" } }));

    let display = spec.to_plan_display_value().expect("serializes");

    assert!(
        !display.to_string().contains(BASH_ENV_LITERAL),
        "the plan display must not carry the literal"
    );
    let set = &display["agents"]["a"]["policy"]["bash_env"]["set"];
    assert!(set["MODE"] == json!("***"), "the literal shows as `***`");
    assert_eq!(set["API_KEY"], json!({ "$secret": "TOKEN" }));
}

#[test]
fn bash_env_set_is_listed_in_the_secret_handle_hint() {
    let mut value = minimal();
    let mut cfg = agent();
    cfg["system"] = json!({ "$secret": "TOKEN" });
    value["agents"] = json!({ "a": cfg });

    let err = parse(value).expect_err("a system prompt takes no handle");

    assert!(
        err.contains("secret handles go in") && err.contains("bash_env.set"),
        "{err}"
    );
}
