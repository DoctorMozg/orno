//! Cross-field validation of a `plan()` result, driven through
//! `PipelineSpec::from_plan_value` so each case reads like a pipeline.

#![allow(clippy::needless_pass_by_value)] // json! literals are cheapest to pass by value

use rstest::rstest;
use serde_json::{Value, json};

use super::{PipelineSpec, checks};

fn policy() -> Value {
    json!({
        "max_iterations": 3, "max_total_tokens": 1000, "max_tool_calls": 5,
        "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false
    })
}

fn agent(tools: &[&str]) -> Value {
    json!({ "model": "m", "provider": "openai", "allowed_tools": tools, "policy": policy() })
}

fn agent_with(tools: &[&str], policy_patch: Value) -> Value {
    let mut cfg = agent(tools);
    for (key, value) in policy_patch.as_object().expect("patch is an object") {
        cfg["policy"][key] = value.clone();
    }
    cfg
}

fn spec(agents: Value, mcp_servers: Value) -> Value {
    json!({
        "budget": { "max_agent_calls": 2, "timeout_secs": 60 },
        "agents": agents,
        "mcp_servers": mcp_servers,
    })
}

#[test]
fn plan_masks_oauth_scope_and_preserves_local_schema_pointer() {
    let mut cfg = agent(&[]);
    cfg["output_schema"] = json!({
        "type": "object",
        "properties": { "result": { "type": "string" }, "copy": { "$ref": "#/properties/result" } }
    });
    let plan = spec(
        json!({ "fixture": cfg }),
        json!({
            "fixture": { "transport": "http", "url": "https://mcp.example.invalid/rpc",
                         "auth": { "kind": "oauth_client_secret", "client_id": "fixture-client",
                                   "client_secret": "fixture-secret", "scopes": ["properties"] } }
        }),
    );
    let displayed = check(plan)
        .expect("valid plan")
        .to_plan_display_value()
        .expect("display plan");
    assert_eq!(
        displayed["mcp_servers"]["fixture"]["auth"]["scopes"][0],
        "***"
    );
    let schema = &displayed["agents"]["fixture"]["output_schema"];
    let reference = schema["properties"]["copy"]["$ref"]
        .as_str()
        .expect("reference");
    assert_eq!(reference, "#/properties/result");
    assert_eq!(
        schema.pointer(&reference[1..]),
        Some(&json!({"type": "string"}))
    );
}

#[test]
fn masked_schema_errors_hide_dynamic_instance_keys() {
    let canary = "fixture-sensitive-map-key";
    let mut cfg = agent(&[]);
    cfg["model"] = json!(42);
    let plan = spec(json!({ canary: cfg }), json!({}));
    let error = PipelineSpec::from_plan_value_with(
        plan,
        &[],
        &super::ValidationOptions::default().with_masked_schema_errors(),
    )
    .expect_err("invalid model")
    .to_string();
    assert!(!error.contains(canary), "diagnostic exposes the map key");
    assert!(
        error.contains("model") && error.contains("string"),
        "{error}"
    );
}

fn stdio() -> Value {
    json!({ "transport": "stdio", "command": ["srv"] })
}

fn check(value: Value) -> Result<PipelineSpec, String> {
    PipelineSpec::from_plan_value(value, &[]).map_err(|e| e.to_string())
}

fn rejection(value: Value) -> String {
    check(value).expect_err("spec must be rejected")
}

/// Accepted when `rejected_for` is empty, otherwise rejected with every needle in the error.
fn assert_outcome(result: Result<PipelineSpec, String>, rejected_for: &[&str]) {
    match result {
        Ok(_) => assert!(
            rejected_for.is_empty(),
            "accepted, expected a rejection naming {rejected_for:?}"
        ),
        Err(err) => {
            assert!(!rejected_for.is_empty(), "expected acceptance: {err}");
            for needle in rejected_for {
                assert!(err.contains(needle), "missing `{needle}` in {err}");
            }
        },
    }
}

fn ro_root(path: &str) -> Value {
    json!({ "path": path, "mode": "ro" })
}

fn rw_root(path: &str) -> Value {
    json!({ "path": path, "mode": "rw" })
}

const NEEDS_MUTATIONS: &str = "requires mutations but allow_mutations is false";
const NEEDS_NETWORK: &str = "requires network but allow_network is false";

/// Accepted when `expected` is empty, otherwise rejected naming `tool` for exactly those gates.
fn assert_effect_gates(result: Result<PipelineSpec, String>, tool: &str, expected: &[&str]) {
    if expected.is_empty() {
        result.expect("the declared effect is granted");
        return;
    }
    let err = result.expect_err("the declared effect is not granted");
    for needle in [NEEDS_MUTATIONS, NEEDS_NETWORK] {
        assert_eq!(
            err.contains(&format!("`{tool}` {needle}")),
            expected.contains(&needle),
            "{needle}: {err}"
        );
    }
}

#[rstest]
#[case::stdio_without_command(
    json!({ "transport": "stdio", "command": [] }),
    "stdio transport requires a non-empty `command:` argv"
)]
#[case::stdio_zero_timeout(
    json!({ "transport": "stdio", "command": ["srv"], "call_timeout_secs": 0 }),
    "`call_timeout_secs` must be greater than zero"
)]
#[case::http_zero_timeout(
    json!({ "transport": "http", "url": "https://mcp.example", "call_timeout_secs": 0 }),
    "`call_timeout_secs` must be greater than zero"
)]
#[case::stdio_zero_startup_timeout(
    json!({ "transport": "stdio", "command": ["srv"], "startup_timeout_secs": 0 }),
    "`startup_timeout_secs` must be greater than zero"
)]
#[case::http_zero_startup_timeout(
    json!({ "transport": "http", "url": "https://mcp.example", "startup_timeout_secs": 0 }),
    "`startup_timeout_secs` must be greater than zero"
)]
#[case::plain_http_remote(
    json!({ "transport": "http", "url": "http://mcp.example" }),
    "only allowed for loopback"
)]
#[case::unsupported_scheme(
    json!({ "transport": "http", "url": "ftp://mcp.example" }),
    "scheme `ftp` not permitted"
)]
#[case::credentials_in_url(
    json!({ "transport": "http", "url": "https://u:p@mcp.example" }),
    "credentials"
)]
#[case::https_to_metadata_ip(
    json!({ "transport": "http", "url": "https://169.254.169.254/" }),
    "blocked range"
)]
#[case::auth_and_authorization_header(
    json!({
        "transport": "http",
        "url": "https://mcp.example",
        "auth": { "kind": "basic", "user": "u", "password": "p" },
        "headers": { "Authorization": "Bearer x" },
    }),
    "either `auth` or an `Authorization` header, not both"
)]
#[case::oauth_secret_and_authorization_header(
    json!({
        "transport": "http",
        "url": "https://mcp.example",
        "auth": { "kind": "oauth_client_secret", "client_id": "c", "client_secret": "s" },
        "headers": { "authorization": "Bearer x" },
    }),
    "either `auth` or an `Authorization` header, not both"
)]
#[case::oauth_jwt_and_authorization_header(
    json!({
        "transport": "http",
        "url": "https://mcp.example",
        "auth": { "kind": "oauth_private_key_jwt", "client_id": "c",
                  "private_key": "k", "algorithm": "ES256" },
        "headers": { "Authorization": "Bearer x" },
    }),
    "either `auth` or an `Authorization` header, not both"
)]
#[case::oauth_empty_client_id(
    json!({
        "transport": "http",
        "url": "https://mcp.example",
        "auth": { "kind": "oauth_client_secret", "client_id": "", "client_secret": "s" },
    }),
    "`auth.client_id` must not be empty"
)]
#[case::oauth_scope_with_whitespace(
    json!({
        "transport": "http",
        "url": "https://mcp.example",
        "auth": { "kind": "oauth_client_secret", "client_id": "c", "client_secret": "s",
                  "scopes": ["read write"] },
    }),
    "`auth.scopes` entries must be non-empty and contain no whitespace"
)]
#[case::oauth_relative_resource(
    json!({
        "transport": "http",
        "url": "https://mcp.example",
        "auth": { "kind": "oauth_client_secret", "client_id": "c", "client_secret": "s",
                  "resource": "mcp/v1" },
    }),
    "`auth.resource` must be an absolute url without a fragment"
)]
#[case::oauth_resource_with_fragment(
    json!({
        "transport": "http",
        "url": "https://mcp.example",
        "auth": { "kind": "oauth_client_secret", "client_id": "c", "client_secret": "s",
                  "resource": "https://mcp.example/mcp#x" },
    }),
    "`auth.resource` must be an absolute url without a fragment"
)]
#[case::oauth_empty_audience(
    json!({
        "transport": "http",
        "url": "https://mcp.example",
        "auth": { "kind": "oauth_private_key_jwt", "client_id": "c", "private_key": "k",
                  "algorithm": "ES256", "audience": "" },
    }),
    "`auth.audience` must not be empty"
)]
fn bad_mcp_server_is_rejected_by_name(#[case] server: Value, #[case] needle: &str) {
    let err = rejection(spec(json!({}), json!({ "broken": server })));
    assert!(
        err.contains("mcp_servers.`broken`") && err.contains(needle),
        "{err}"
    );
}

#[test]
fn unsupported_jwt_algorithm_is_rejected_by_the_schema() {
    let server = json!({
        "transport": "http",
        "url": "https://mcp.example",
        "auth": { "kind": "oauth_private_key_jwt", "client_id": "c", "private_key": "k",
                  "algorithm": "PS256" },
    });
    let err = rejection(spec(json!({}), json!({ "broken": server })));
    assert!(err.contains("PS256"), "{err}");
}

#[rstest]
#[case::loopback_http("http://localhost:8080/mcp")]
#[case::loopback_ip("http://127.0.0.1:8080/mcp")]
#[case::remote_https("https://mcp.example/mcp")]
fn acceptable_mcp_urls_pass(#[case] url: &str) {
    check(spec(
        json!({}),
        json!({ "ok": { "transport": "http", "url": url } }),
    ))
    .expect("url is acceptable");
}

#[rstest]
#[case::client_secret(json!({
    "kind": "oauth_client_secret", "client_id": "c",
    "client_secret": { "$secret": "S" }, "scopes": ["read", "write"],
    "resource": "https://mcp.example/mcp",
}))]
#[case::client_secret_minimal(json!({
    "kind": "oauth_client_secret", "client_id": "c", "client_secret": { "$secret": "S" },
}))]
#[case::private_key_jwt(json!({
    "kind": "oauth_private_key_jwt", "client_id": "c", "private_key": { "$secret": "S" },
    "algorithm": "RS512", "audience": "https://idp.example",
}))]
fn oauth_auth_blocks_are_accepted(#[case] auth: Value) {
    let server = json!({ "transport": "http", "url": "https://mcp.example/mcp", "auth": auth });
    PipelineSpec::from_plan_value(spec(json!({}), json!({ "ok": server })), &["S".to_string()])
        .expect("oauth auth is acceptable");
}

#[rstest]
#[case::webfetch_needs_network("WebFetch", (false, false, false), "allow_network is false")]
#[case::edit_needs_mutations("Edit", (false, false, false), "allow_mutations is false")]
#[case::bash_needs_network("Bash", (true, false, false), "allow_network is false")]
#[case::setstate_needs_context_writes("SetState", (false, false, false), "allow_context_writes is false")]
#[case::unknown_tool("Teleport", (true, true, true), "not a known builtin")]
#[case::mcp_tool_needs_mutations("mcp.srv.x", (false, true, false), "allow_mutations is false")]
#[case::mcp_tool_needs_network("mcp.srv.x", (true, false, false), "allow_network is false")]
fn tool_gates_and_names_are_checked(
    #[case] tool: &str,
    #[case] (mutations, network, context_writes): (bool, bool, bool),
    #[case] expected: &str,
) {
    let cfg = agent_with(
        &[tool],
        json!({
            "allow_mutations": mutations, "allow_network": network,
            "allow_context_writes": context_writes, "unconfined_shell": true,
        }),
    );
    let err = rejection(spec(json!({ "a": cfg }), json!({ "srv": stdio() })));
    assert!(
        err.contains(&format!("`{tool}`")) && err.contains(expected),
        "{err}"
    );
}

#[rstest]
#[case::empty_tool("mcp.srv.")]
#[case::empty_server("mcp..x")]
#[case::missing_tool("mcp.srv")]
#[case::empty_inner_segment("mcp.srv..x")]
fn malformed_mcp_reference_is_rejected(#[case] tool: &str) {
    let cfg = agent_with(
        &[tool],
        json!({ "allow_mutations": true, "allow_network": true }),
    );
    let err = rejection(spec(json!({ "a": cfg }), json!({ "srv": stdio() })));
    assert!(err.contains(tool), "{err}");
}

#[test]
fn mcp_tool_naming_an_undeclared_server_is_rejected() {
    let cfg = agent_with(
        &["mcp.ghost.x"],
        json!({ "allow_mutations": true, "allow_network": true }),
    );
    let err = rejection(spec(json!({ "a": cfg }), json!({})));
    assert!(err.contains("undeclared MCP server `ghost`"), "{err}");
}

#[test]
fn mcp_tool_names_may_contain_dots() {
    let cfg = agent_with(
        &["mcp.srv.a.b"],
        json!({ "allow_mutations": true, "allow_network": true }),
    );
    check(spec(json!({ "a": cfg }), json!({ "srv": stdio() }))).expect("dotted tool name");
}

#[rstest]
#[case::iterations("max_iterations", 0, "max_iterations must be > 0")]
#[case::tokens("max_total_tokens", 0, "max_total_tokens must be > 0")]
fn zero_budgets_are_rejected(#[case] field: &str, #[case] value: u64, #[case] expected: &str) {
    let cfg = agent_with(&[], json!({ field: value }));
    let err = rejection(spec(json!({ "a": cfg }), json!({})));
    assert!(err.contains("agent `a`") && err.contains(expected), "{err}");
}

#[test]
fn tools_with_a_zero_tool_call_budget_are_rejected() {
    let cfg = agent_with(&["Read"], json!({ "max_tool_calls": 0 }));
    let err = rejection(spec(json!({ "a": cfg }), json!({})));
    assert!(err.contains("max_tool_calls is 0"), "{err}");
}

#[test]
fn every_problem_is_reported_in_one_run() {
    let cfg = agent_with(&["Teleport"], json!({ "max_iterations": 0 }));
    let err = rejection(spec(
        json!({ "a": cfg }),
        json!({ "bad": { "transport": "stdio", "command": [] } }),
    ));
    assert!(err.contains("3 errors:"), "{err}");
}

#[rstest]
#[case::summarize_without_cap("summarize", None, true)]
#[case::summarize_with_cap("summarize", Some(1000), false)]
#[case::truncate_without_cap("truncate", None, false)]
fn summarize_needs_a_history_cap(
    #[case] strategy: &str,
    #[case] cap: Option<u64>,
    #[case] rejected: bool,
) {
    let patch = json!({ "on_history_overflow": strategy, "max_message_history_bytes": cap });
    let result = check(spec(json!({ "a": agent_with(&[], patch) }), json!({})));
    match (result, rejected) {
        (Err(err), true) => assert!(
            err.contains("`a`") && err.contains("max_message_history_bytes"),
            "{err}"
        ),
        (Ok(_), false) => {},
        (other, _) => panic!("unexpected result: {other:?}"),
    }
}

fn schema_agent(policy_patch: Value) -> Value {
    let mut cfg = agent_with(&[], policy_patch);
    cfg["output_schema"] = json!({ "type": "object" });
    cfg
}

#[rstest]
#[case::parse_retries_too_high(agent_with(&[], json!({ "max_parse_retries": 11 })), Some("max_parse_retries must be at most 10"))]
#[case::parse_retries_at_cap(agent_with(&[], json!({ "max_parse_retries": 10 })), None)]
#[case::corrections_too_high(schema_agent(json!({ "max_output_corrections": 11 })), Some("max_output_corrections must be at most 10"))]
#[case::corrections_without_schema(agent_with(&[], json!({ "max_output_corrections": 1 })), Some("max_output_corrections needs an output_schema"))]
#[case::corrections_with_schema(schema_agent(json!({ "max_output_corrections": 0 })), None)]
#[case::wrap_up_with_schema(schema_agent(json!({ "on_iteration_limit": "wrap_up" })), Some("conflicts with output_schema"))]
#[case::wrap_up_single_iteration(agent_with(&[], json!({ "on_iteration_limit": "wrap_up", "max_iterations": 1 })), Some("needs max_iterations >= 2"))]
#[case::wrap_up_plain(agent_with(&[], json!({ "on_iteration_limit": "wrap_up" })), None)]
#[case::feedback_modes(agent_with(&[], json!({ "on_tool_denied": "feedback", "on_unknown_tool": "feedback" })), None)]
#[case::removed_on_parse_error(agent_with(&[], json!({ "on_parse_error": "fail" })), Some("on_parse_error"))]
fn recovery_policies_are_checked(#[case] agent: Value, #[case] rejected_for: Option<&str>) {
    let result = check(spec(json!({ "a": agent }), json!({})));
    match (result, rejected_for) {
        (Err(err), Some(expected)) => assert!(err.contains(expected), "{err}"),
        (Ok(_), None) => {},
        (other, _) => panic!("unexpected result: {other:?}"),
    }
}

#[rstest]
#[case::domains(json!({ "allowed_domains": ["api.test"] }), Some("`allowed_domains`"))]
#[case::roots(json!({ "roots": ["."] }), Some("`roots`"))]
#[case::both(json!({ "allowed_domains": ["api.test"], "roots": ["."] }), Some("`allowed_domains` and `roots`"))]
#[case::acknowledged(json!({ "allowed_domains": ["api.test"], "roots": ["."], "unconfined_shell": true }), None)]
#[case::no_confinement(json!({}), None)]
fn bash_next_to_confinement_needs_unconfined_shell(
    #[case] patch: Value,
    #[case] rejected_for: Option<&str>,
) {
    let mut patch = patch;
    patch["allow_mutations"] = json!(true);
    patch["allow_network"] = json!(true);
    let result = check(spec(
        json!({ "a": agent_with(&["Bash"], patch) }),
        json!({}),
    ));
    match (result, rejected_for) {
        (Ok(_), None) => {},
        (Err(err), Some(what)) => assert!(
            err.contains("`a`") && err.contains(what) && err.contains("unconfined_shell"),
            "{err}"
        ),
        (other, _) => panic!("unexpected result: {other:?}"),
    }
}

#[rstest]
#[case::read("Read")]
#[case::write("Write")]
#[case::edit("Edit")]
#[case::bash("Bash")]
fn several_roots_are_accepted_for_the_jailed_tools(#[case] tool: &str) {
    let cfg = agent_with(
        &[tool],
        json!({ "roots": ["/a", "/b"], "allow_mutations": true, "allow_network": true, "unconfined_shell": true }),
    );
    check(spec(json!({ "a": cfg }), json!({}))).expect("every root is enforced");
}

#[rstest]
#[case::escape("/work/../etc")]
#[case::relative("../outside")]
fn parent_dir_in_roots_is_rejected(#[case] root: &str) {
    let cfg = agent_with(&[], json!({ "roots": [root] }));
    let err = rejection(spec(json!({ "a": cfg }), json!({})));
    assert!(err.contains("contains `..`"), "{err}");
}

#[rstest]
#[case::split_across_servers(&["srv", "srv_a"], ["mcp.srv.a_b", "mcp.srv_a.b"])]
#[case::dotted_tool_on_one_server(&["srv"], ["mcp.srv.a.b", "mcp.srv.a_b"])]
fn colliding_wire_names_are_rejected(#[case] servers: &[&str], #[case] tools: [&str; 2]) {
    let mcp: serde_json::Map<String, Value> = servers
        .iter()
        .map(|s| ((*s).to_string(), stdio()))
        .collect();
    let cfg = agent_with(
        &tools,
        json!({ "allow_mutations": true, "allow_network": true }),
    );
    let err = rejection(spec(json!({ "a": cfg }), Value::Object(mcp)));
    assert!(err.contains("both map to tool name"), "{err}");
}

#[test]
fn server_names_where_one_prefixes_the_other_are_rejected() {
    let err = rejection(spec(
        json!({}),
        json!({ "foo": stdio(), "foo_bar": stdio() }),
    ));
    assert!(err.contains("underscore-prefix"), "{err}");
}

mod delegation {
    use super::*;

    fn parent_and_child(parent_patch: Value, child_patch: Value, child_roots: Value) -> Value {
        let mut parent_patch = parent_patch;
        parent_patch["max_subagent_depth"] = parent_patch
            .get("max_subagent_depth")
            .cloned()
            .unwrap_or(json!(2));
        let mut child_patch = child_patch;
        if !child_roots.is_null() {
            child_patch["roots"] = child_roots;
        }
        spec(
            json!({
                "parent": agent_with(&["subagent.child"], parent_patch),
                "child": agent_with(&[], child_patch),
            }),
            json!({}),
        )
    }

    #[test]
    fn unknown_child_is_rejected() {
        let cfg = agent_with(&["subagent.ghost"], json!({ "max_subagent_depth": 1 }));
        let err = rejection(spec(json!({ "a": cfg }), json!({})));
        assert!(err.contains("undeclared agent `ghost`"), "{err}");
    }

    #[rstest]
    #[case::mutations(json!({ "allow_mutations": true }), "allow_mutations")]
    #[case::network(json!({ "allow_network": true }), "allow_network")]
    #[case::context_writes(json!({ "allow_context_writes": true }), "allow_context_writes")]
    fn a_more_permissive_child_is_rejected(#[case] child: Value, #[case] flag: &str) {
        let err = rejection(parent_and_child(json!({}), child, Value::Null));
        assert!(
            err.contains(&format!("({flag}=false) cannot delegate to `child`")),
            "{err}"
        );
    }

    #[test]
    fn an_equal_or_stricter_child_is_accepted() {
        check(parent_and_child(
            json!({ "allow_mutations": true }),
            json!({ "max_subagent_depth": 1 }),
            Value::Null,
        ))
        .expect("child is stricter");
    }

    #[test]
    fn child_roots_must_sit_inside_the_parent_roots() {
        let err = rejection(parent_and_child(
            json!({ "roots": ["/work"] }),
            json!({ "max_subagent_depth": 1 }),
            json!(["/elsewhere"]),
        ));
        assert!(
            err.contains("`child`") && err.contains("is not a subdirectory"),
            "{err}"
        );
    }

    #[test]
    fn child_depth_must_drop_below_the_parent() {
        let err = rejection(parent_and_child(
            json!({ "max_subagent_depth": 1 }),
            json!({ "max_subagent_depth": 1 }),
            Value::Null,
        ));
        assert!(err.contains("max_subagent_depth"), "{err}");
    }

    #[rstest]
    #[case::rw_in_rw(json!(["/work"]), json!(["/work/sub"]), &[])]
    #[case::rw_object_in_rw(json!(["/work"]), json!([rw_root("/work/sub")]), &[])]
    #[case::ro_in_rw(json!(["/work"]), json!(["/work/a", ro_root("/work/b")]), &[])]
    #[case::ro_in_ro(
        json!(["/work", ro_root("/data")]), json!(["/work/a", ro_root("/data/sub")]), &[]
    )]
    #[case::unjailed_parent(json!([]), json!(["/work", ro_root("/data")]), &[])]
    #[case::rw_in_ro(
        json!(["/work", ro_root("/data")]), json!(["/data/sub"]),
        &["`child`", "/data/sub", "`rw` root"]
    )]
    #[case::ro_outside(
        json!(["/work"]), json!(["/work/a", ro_root("/elsewhere")]),
        &["`child`", "/elsewhere", "is not a subdirectory of any parent root"]
    )]
    #[case::rw_beside_nested_ro(
        json!(["/work", ro_root("/work/vendor")]), json!(["/work/src"]), &[]
    )]
    #[case::ro_in_nested_ro(
        json!(["/work", ro_root("/work/vendor")]),
        json!(["/work/src", ro_root("/work/vendor/x")]),
        &[]
    )]
    #[case::rw_under_nested_ro(
        json!(["/work", ro_root("/work/vendor")]), json!(["/work/vendor/x"]),
        &["`child`", "`/work/vendor/x`", "`/work/vendor`"]
    )]
    #[case::rw_equal_to_nested_ro(
        json!(["/work", ro_root("/work/vendor")]), json!(["/work/vendor"]),
        &["`child`", "`/work/vendor`"]
    )]
    #[case::rw_containing_nested_ro(
        json!(["/work", ro_root("/work/vendor")]), json!(["/work"]),
        &["`child`", "`/work`", "`/work/vendor`"]
    )]
    fn child_root_modes_compose_down(
        #[case] parent_roots: Value,
        #[case] child_roots: Value,
        #[case] rejected_for: &[&str],
    ) {
        let value = parent_and_child(
            json!({ "roots": parent_roots }),
            json!({ "max_subagent_depth": 1 }),
            child_roots,
        );
        assert_outcome(check(value), rejected_for);
    }
}

mod cost {
    use super::*;

    #[test]
    fn a_cost_cap_needs_a_price_on_every_agent() {
        let mut value = spec(json!({ "a": agent(&[]) }), json!({}));
        value["budget"]["max_cost_usd"] = json!(1.0);
        let err = rejection(value);
        assert!(
            err.contains("agents.a") && err.contains("no `price`"),
            "{err}"
        );
    }

    #[test]
    fn a_priced_agent_satisfies_the_cost_cap() {
        let mut cfg = agent(&[]);
        cfg["price"] = json!({ "input_usd_per_mtok": 1.0, "output_usd_per_mtok": 2.0 });
        let mut value = spec(json!({ "a": cfg }), json!({}));
        value["budget"]["max_cost_usd"] = json!(1.0);
        check(value).expect("priced");
    }

    #[test]
    fn a_negative_cache_read_price_is_rejected() {
        let mut cfg = agent(&[]);
        cfg["price"] = json!({
            "input_usd_per_mtok": 1.0, "output_usd_per_mtok": 2.0, "cache_read_usd_per_mtok": -0.1,
        });
        let err = rejection(spec(json!({ "a": cfg }), json!({})));
        assert!(err.contains("cache_read_usd_per_mtok"), "{err}");
    }
}

mod output_schema {
    use super::*;

    #[test]
    fn a_schema_that_does_not_compile_is_rejected() {
        let mut cfg = agent(&[]);
        cfg["output_schema"] = json!({ "type": "nonsense" });
        let err = rejection(spec(json!({ "a": cfg }), json!({})));
        assert!(err.contains("agent `a`"), "{err}");
    }
}

mod endpoints {
    use std::collections::BTreeMap;

    use super::*;
    use crate::pipeline::SecretString;

    fn headers(entries: &[(&str, SecretString)]) -> BTreeMap<String, SecretString> {
        entries
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect()
    }

    #[rstest]
    #[case::remote_http("http://api.example", "base_url")]
    #[case::bad_scheme("ftp://api.example", "scheme `ftp`")]
    #[case::userinfo("https://u:s3cr3t@api.example/v1", "credentials")]
    #[case::user_only("https://s3cr3t@api.example/v1", "credentials")]
    fn a_bad_base_url_is_rejected_without_quoting_it(#[case] url: &str, #[case] needle: &str) {
        let err = checks::check_endpoint("a", Some(url), &BTreeMap::new())
            .expect_err("url must be rejected")
            .to_string();
        assert!(err.contains("agent `a`") && err.contains(needle), "{err}");
        assert!(!err.contains(url), "the url may carry a secret: {err}");
        assert!(!err.contains("s3cr3t"), "{err}");
    }

    #[test]
    fn a_bad_header_name_or_value_is_rejected_without_quoting_the_value() {
        let err = checks::check_endpoint(
            "a",
            None,
            &headers(&[
                ("Bad Header", "v".into()),
                ("X-Ok", SecretString::from("line\nbreak")),
            ]),
        )
        .expect_err("headers must be rejected")
        .to_string();
        assert!(
            err.contains("`Bad Header` is not a valid header name"),
            "{err}"
        );
        assert!(
            err.contains("header `X-Ok`") && !err.contains("break"),
            "{err}"
        );
    }

    #[test]
    fn an_unresolved_secret_header_is_not_checked_yet() {
        checks::check_endpoint(
            "a",
            Some("https://api.example"),
            &headers(&[("Authorization", SecretString::secret("TOKEN"))]),
        )
        .expect("a reference has no text to check");
    }
}

mod warnings {
    use std::collections::BTreeMap;

    use super::*;

    fn agents_of(value: &Value) -> BTreeMap<String, super::super::AgentConfig> {
        serde_json::from_value(value.clone()).expect("agents parse")
    }

    #[test]
    fn a_domain_list_without_network_warns_without_failing() {
        let cfg = agent_with(&[], json!({ "allowed_domains": ["api.test"] }));
        let agents = json!({ "a": cfg });
        check(spec(agents.clone(), json!({}))).expect("only a warning");
        let warnings = checks::warnings(&agents_of(&agents));
        assert!(
            warnings.iter().any(|w| w.contains("will never apply")),
            "{warnings:?}"
        );
    }

    #[rstest]
    #[case::roots(json!({ "roots": ["/w"] }))]
    #[case::domains(json!({ "allowed_domains": ["x.test"], "allow_network": true }))]
    fn mcp_next_to_roots_or_domains_warns(#[case] patch: Value) {
        let mut patch = patch;
        patch["allow_mutations"] = json!(true);
        patch["allow_network"] = json!(true);
        let agents = json!({ "a": agent_with(&["mcp.srv.x"], patch) });
        let warnings = checks::warnings(&agents_of(&agents));
        assert!(
            warnings.iter().any(|w| w.contains("lists MCP tools")),
            "{warnings:?}"
        );
    }
}

mod mcp_references {
    use super::*;

    fn gated(tools: &[&str]) -> Value {
        agent_with(
            tools,
            json!({ "allow_mutations": true, "allow_network": true }),
        )
    }

    #[test]
    fn a_startup_timeout_is_accepted_on_both_transports() {
        let servers = json!({
            "s": { "transport": "stdio", "command": ["srv"], "startup_timeout_secs": 5 },
            "h": { "transport": "http", "url": "https://mcp.example", "startup_timeout_secs": 90 },
        });
        check(spec(
            json!({ "a": gated(&["mcp.s.*", "mcp.h.x"]) }),
            servers,
        ))
        .expect("a positive startup timeout is valid");
    }

    #[test]
    fn concrete_and_wildcard_references_count_from_any_agent() {
        let agents = json!({
            "parent": agent_with(
                &["subagent.child", "mcp.wild.*"],
                json!({ "allow_mutations": true, "allow_network": true, "max_subagent_depth": 1 }),
            ),
            "child": gated(&["mcp.named.tool.with.dots"]),
        });
        let servers = json!({ "wild": stdio(), "named": stdio(), "idle": stdio() });
        let parsed = check(spec(agents, servers)).expect("valid spec");

        let referenced: Vec<_> = parsed.referenced_mcp_servers().into_iter().collect();

        assert_eq!(referenced, ["named", "wild"]);
    }

    #[test]
    fn an_unreferenced_server_warns_without_failing() {
        let value = spec(
            json!({ "a": gated(&["mcp.used.*"]) }),
            json!({ "used": stdio(), "idle": stdio() }),
        );

        let warnings = check(value).expect("only a warning").warnings();

        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(
            warnings[0].contains("MCP server `idle`") && warnings[0].contains("will not start"),
            "{warnings:?}"
        );
    }
}

mod literal_credentials {
    use std::collections::BTreeMap;

    use super::*;

    fn credentials_of(mcp_servers: Value, commands: Value) -> Vec<String> {
        let mut value = spec(json!({ "a": agent(&[]) }), mcp_servers);
        value["commands"] = commands;
        PipelineSpec::from_plan_value(value, &["GH".to_string()])
            .expect("spec is valid")
            .literal_credentials()
            .into_values()
            .collect()
    }

    fn stdio_env(env: Value) -> Value {
        json!({ "s": { "transport": "stdio", "command": ["srv"], "env": env } })
    }

    #[rstest]
    #[case::credential_key(json!({ "GITHUB_TOKEN": "ghp_x" }), Some("ghp_x"))]
    #[case::opaque_value(json!({ "UPSTREAM": "k9Fq2LzP0wXa7RtY" }), Some("k9Fq2LzP0wXa7RtY"))]
    #[case::boolean(json!({ "VERBOSE_OUTPUT": "true" }), None)]
    #[case::short_flag(json!({ "DEBUG": "1" }), None)]
    #[case::short_mixed(json!({ "REGION": "eu-west-1" }), None)]
    #[case::long_word(json!({ "MODE": "read-only-ordinary-label" }), None)]
    #[case::number(json!({ "MAX_BYTES": "12345678901234567" }), None)]
    #[case::path(json!({ "DATA_DIR": "/var/lib/fixture-2026-12" }), None)]
    #[case::plain_url(json!({ "API_BASE": "https://api2.example.test/v1" }), None)]
    #[case::url_with_userinfo(
        json!({ "DB_URL": "postgres://u:pw@db.test/x" }),
        Some("postgres://u:pw@db.test/x")
    )]
    fn stdio_env_literals_are_classified(#[case] env: Value, #[case] expected: Option<&str>) {
        let found = credentials_of(stdio_env(env), json!({}));
        assert_eq!(
            found,
            expected.into_iter().map(String::from).collect::<Vec<_>>()
        );
    }

    #[rstest]
    #[case::short_flag("DEBUG", "1", false)]
    #[case::locale("LANG", "C", false)]
    #[case::credential_key("API_TOKEN", "bash-env-token-canary-2q8w", true)]
    #[case::opaque_value("UPSTREAM", "k9Fq2LzP0wXa7RtY", true)]
    fn bash_env_set_literals_are_classified(
        #[case] key: &str,
        #[case] literal: &str,
        #[case] redacted: bool,
    ) {
        let cfg = agent_with(
            &["Bash"],
            json!({ "allow_mutations": true, "allow_network": true,
                    "bash_env": { "set": { key: literal } } }),
        );
        let credentials = check(spec(json!({ "a": cfg }), json!({})))
            .expect("spec is valid")
            .literal_credentials();
        let expected: BTreeMap<String, String> = redacted
            .then(|| {
                (
                    format!("agents.a.policy.bash_env.set.{key}"),
                    literal.to_string(),
                )
            })
            .into_iter()
            .collect();
        // Fixed message: the map may hold a credential-shaped literal.
        assert!(
            credentials == expected,
            "`bash_env.set.{key}` must be redacted only when named or shaped like a credential \
             (expected redacted={redacted})"
        );
    }

    #[test]
    fn command_env_literal_with_credential_key_is_included() {
        let commands = json!({ "c": { "argv": ["true"], "env": { "NPM_TOKEN": "npm_x" } } });
        assert_eq!(credentials_of(json!({}), commands), ["npm_x"]);
    }

    #[test]
    fn env_display_and_credential_census_agree_across_sites() {
        let env = json!({
            "MODE": "read-only-ordinary-label",
            "API_TOKEN": "fixture-env-token",
            "UPSTREAM": "k9Fq2LzP0wXa7RtY",
        });
        let mut value = spec(
            json!({ "a": agent_with(&["Bash"], json!({
                "allow_mutations": true, "allow_network": true, "bash_env": { "set": env },
            })) }),
            stdio_env(env.clone()),
        );
        value["commands"] = json!({ "c": { "argv": ["true"], "env": env } });
        let parsed = check(value).expect("valid spec");
        let census = parsed.literal_credentials();
        let display = parsed.to_plan_display_value().expect("plan display");

        for (site, shown) in [
            (
                "agents.a.policy.bash_env.set",
                &display["agents"]["a"]["policy"]["bash_env"]["set"],
            ),
            ("mcp_servers.s.env", &display["mcp_servers"]["s"]["env"]),
            ("commands.c.env", &display["commands"]["c"]["env"]),
        ] {
            assert!(
                !census.contains_key(&format!("{site}.MODE")),
                "{site} classifies MODE as a credential"
            );
            assert_eq!(
                shown["MODE"], env["MODE"],
                "{site} obscures an ordinary env value"
            );
            for key in ["API_TOKEN", "UPSTREAM"] {
                let found = census.get(&format!("{site}.{key}")).map(String::as_str);
                assert!(
                    found == env[key].as_str(),
                    "{site} omits {key} from the census"
                );
                assert!(shown[key] == "***", "{site} exposes {key}");
            }
        }
    }

    #[test]
    fn secret_handles_contribute_no_literal() {
        let env = json!({ "GITHUB_TOKEN": { "$secret": "GH" } });
        assert!(credentials_of(stdio_env(env), json!({})).is_empty());
    }

    #[test]
    fn http_header_and_bearer_literals_are_included() {
        let servers = json!({ "h": {
            "transport": "http", "url": "https://mcp.example.test",
            "headers": { "X-Api-Key": "header-literal" },
            "auth": { "kind": "bearer", "token": "bearer-literal" }
        }});
        let mut found = credentials_of(servers, json!({}));
        found.sort();
        assert_eq!(found, ["bearer-literal", "header-literal"]);
    }

    #[test]
    fn oauth_secret_and_private_key_literals_are_included() {
        let servers = json!({
            "a": { "transport": "http", "url": "https://mcp.example.test",
                   "auth": { "kind": "oauth_client_secret", "client_id": "c",
                             "client_secret": "secret-literal" } },
            "b": { "transport": "http", "url": "https://mcp.example.test",
                   "auth": { "kind": "oauth_private_key_jwt", "client_id": "c",
                             "private_key": "key-literal", "algorithm": "ES256" } },
        });
        let mut found = credentials_of(servers, json!({}));
        found.sort();
        assert_eq!(found, ["key-literal", "secret-literal"]);
    }

    #[test]
    fn oauth_secret_handles_contribute_no_literal() {
        let servers = json!({ "a": {
            "transport": "http", "url": "https://mcp.example.test",
            "auth": { "kind": "oauth_client_secret", "client_id": "c",
                      "client_secret": { "$secret": "GH" } }
        }});
        assert!(credentials_of(servers, json!({})).is_empty());
    }

    #[test]
    fn basic_auth_includes_the_encoded_pair() {
        let servers = json!({ "h": {
            "transport": "http", "url": "https://mcp.example.test",
            "auth": { "kind": "basic", "user": "bot", "password": "pw-literal" }
        }});
        let mut found = credentials_of(servers, json!({}));
        found.sort();
        // The redactor derives the base64 form sent on the wire from the pair.
        assert_eq!(found, ["bot:pw-literal", "pw-literal"]);
    }
}

mod credential_env_warnings {
    use super::*;

    const TOKEN_CANARY: &str = "bash-env-warn-canary-8m4v";

    #[test]
    fn a_bash_env_literal_under_a_credential_key_suggests_a_secret() {
        let cfg = agent_with(
            &["Bash"],
            json!({ "allow_mutations": true, "allow_network": true,
                    "bash_env": { "set": { "API_TOKEN": TOKEN_CANARY, "DEBUG": "1" } } }),
        );
        let warnings: Vec<String> = check(spec(json!({ "a": cfg }), json!({})))
            .expect("only a warning")
            .warnings()
            .into_iter()
            .filter(|w| w.contains("bash_env"))
            .map(|w| w.replace(TOKEN_CANARY, "<value>"))
            .collect();
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(
            warnings[0].contains("agents.a.policy.bash_env.set.API_TOKEN")
                && warnings[0].contains(r#"secret("API_TOKEN")"#),
            "{warnings:?}"
        );
        assert!(
            !warnings[0].contains("<value>"),
            "the warning echoes the value"
        );
    }

    #[test]
    fn a_literal_under_a_credential_key_suggests_a_secret() {
        let reaches_s = agent_with(
            &["mcp.s.*"],
            json!({ "allow_mutations": true, "allow_network": true }),
        );
        let mut value = spec(
            json!({ "a": reaches_s }),
            json!({ "s": { "transport": "stdio", "command": ["srv"],
                           "env": { "GITHUB_TOKEN": "ghp_x", "DEBUG": "1" } } }),
        );
        value["commands"] =
            json!({ "c": { "argv": ["true"], "env": { "API_KEY": { "$secret": "K" } } } });
        let warnings = PipelineSpec::from_plan_value(value, &["K".to_string()])
            .expect("only a warning")
            .warnings();
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(
            warnings[0].contains("mcp_servers.s.env.GITHUB_TOKEN"),
            "{warnings:?}"
        );
        assert!(
            warnings[0].contains(r#"secret("GITHUB_TOKEN")"#),
            "{warnings:?}"
        );
    }
}

mod price_cache_write {
    use super::*;

    fn with_price(rates: Value) -> Value {
        let mut price = json!({ "input_usd_per_mtok": 3.0, "output_usd_per_mtok": 15.0 });
        for (key, value) in rates.as_object().expect("rates are an object") {
            price[key] = value.clone();
        }
        let mut cfg = agent(&[]);
        cfg["price"] = price;
        spec(json!({ "a": cfg }), json!({}))
    }

    fn priced(rates: Value) -> PipelineSpec {
        check(with_price(rates)).expect("valid price")
    }

    #[test]
    fn price_cache_write_rates_are_parsed() {
        let parsed = priced(json!({
            "cache_write_usd_per_mtok": 3.75, "cache_write_1h_usd_per_mtok": 6.0,
        }));
        let price = parsed.agents["a"].price.expect("price is set");
        assert_eq!(price.cache_write_usd_per_mtok, Some(3.75));
        assert_eq!(price.cache_write_1h_usd_per_mtok, Some(6.0));
    }

    #[test]
    fn price_cache_write_rates_default_to_unset() {
        let price = priced(json!({})).agents["a"].price.expect("price is set");
        assert_eq!(price.cache_write_usd_per_mtok, None);
        assert_eq!(price.cache_write_1h_usd_per_mtok, None);
    }

    #[test]
    fn price_cache_write_zero_rates_are_accepted() {
        let parsed = priced(json!({
            "cache_write_usd_per_mtok": 0.0, "cache_write_1h_usd_per_mtok": 0.0,
        }));
        let price = parsed.agents["a"].price.expect("price is set");
        assert_eq!(price.cache_write_usd_per_mtok, Some(0.0));
        assert_eq!(price.cache_write_1h_usd_per_mtok, Some(0.0));
    }

    #[rstest]
    fn price_cache_write_negative_rate_is_rejected(
        #[values("cache_write_usd_per_mtok", "cache_write_1h_usd_per_mtok")] field: &str,
    ) {
        let err = rejection(with_price(json!({ field: -0.1 })));
        assert!(
            err.contains(&format!("price.{field} must be a finite number >= 0")),
            "{err}"
        );
    }
}

mod max_output_tokens {
    use super::*;

    fn budget(window: u32) -> Value {
        json!({ "context_budget": { "window_tokens": window, "completion_reserve": 100 } })
    }

    fn capped(cap: Option<u32>, plan_window: Option<u32>, agent_window: Option<u32>) -> Value {
        let patch = cap.map_or_else(|| json!({}), |cap| json!({ "max_output_tokens": cap }));
        let mut cfg = agent_with(&[], patch);
        if let Some(window) = agent_window {
            cfg["middleware"] = budget(window);
        }
        let mut value = spec(json!({ "a": cfg }), json!({}));
        if let Some(window) = plan_window {
            value["middleware"] = budget(window);
        }
        value
    }

    #[rstest]
    #[case::omitted(None, None, None)]
    #[case::one(Some(1), None, None)]
    #[case::large_without_context_budget(Some(100_000), None, None)]
    #[case::below_agent_window(Some(999), None, Some(1000))]
    #[case::below_plan_window(Some(999), Some(1000), None)]
    #[case::agent_window_overrides_plan_window(Some(5000), Some(1000), Some(8000))]
    fn max_output_tokens_is_accepted(
        #[case] cap: Option<u32>,
        #[case] plan_window: Option<u32>,
        #[case] agent_window: Option<u32>,
    ) {
        let parsed = check(capped(cap, plan_window, agent_window)).expect("valid cap");
        assert_eq!(parsed.agents["a"].policy.max_output_tokens, cap);
    }

    #[test]
    fn max_output_tokens_ignores_a_plan_budget_the_agent_disables() {
        let mut value = capped(Some(100_000), Some(1000), None);
        value["agents"]["a"]["middleware"] = json!({ "context_budget": false });
        let parsed = check(value).expect("the agent has no context budget");
        assert_eq!(parsed.agents["a"].policy.max_output_tokens, Some(100_000));
    }

    #[test]
    fn max_output_tokens_zero_is_rejected() {
        let err = rejection(capped(Some(0), None, None));
        assert!(err.contains("max_output_tokens"), "{err}");
    }

    #[rstest]
    #[case::equal_to_agent_window(1000, None, Some(1000))]
    #[case::above_agent_window(5000, None, Some(1000))]
    #[case::equal_to_plan_window(1000, Some(1000), None)]
    #[case::above_plan_window(5000, Some(1000), None)]
    #[case::above_agent_window_below_plan_window(5000, Some(8000), Some(1000))]
    fn max_output_tokens_not_below_window_is_rejected(
        #[case] cap: u32,
        #[case] plan_window: Option<u32>,
        #[case] agent_window: Option<u32>,
    ) {
        let err = rejection(capped(Some(cap), plan_window, agent_window));
        assert!(
            err.contains("max_output_tokens") && err.contains("window_tokens"),
            "{err}"
        );
    }
}

mod retry {
    use super::*;
    use crate::pipeline::RetryPolicy;

    const fn retry_policy(max_attempts: u32, base_delay_ms: u64, max_delay_ms: u64) -> RetryPolicy {
        RetryPolicy {
            max_attempts,
            base_delay_ms,
            max_delay_ms,
        }
    }

    const DEFAULT_RETRY: RetryPolicy = retry_policy(3, 500, 8000);
    const PLAN_RETRY: RetryPolicy = retry_policy(2, 100, 1000);
    const AGENT_RETRY: RetryPolicy = retry_policy(5, 200, 4000);

    fn retry_json(attempts: u32, base: u64, max: u64) -> Value {
        json!({ "max_attempts": attempts, "base_delay_ms": base, "max_delay_ms": max })
    }

    fn retry_policy_json(retry: RetryPolicy) -> Value {
        retry_json(retry.max_attempts, retry.base_delay_ms, retry.max_delay_ms)
    }

    fn with_retry(scope: &str, retry: Value) -> Value {
        match scope {
            "plan" => {
                let mut value = spec(json!({ "a": agent(&[]) }), json!({}));
                value["retry"] = retry;
                value
            },
            "agent" => {
                let mut cfg = agent(&[]);
                cfg["retry"] = retry;
                spec(json!({ "a": cfg }), json!({}))
            },
            other => unreachable!("unknown retry scope `{other}`"),
        }
    }

    #[test]
    fn retry_policy_default_is_three_attempts_from_500_to_8000_ms() {
        assert_eq!(RetryPolicy::default(), DEFAULT_RETRY);
    }

    #[rstest]
    #[case::defaults(retry_json(3, 500, 8000))]
    #[case::one_attempt(retry_json(1, 500, 8000))]
    #[case::ten_attempts(retry_json(10, 500, 8000))]
    #[case::smallest_base(retry_json(3, 1, 1))]
    #[case::equal_delays(retry_json(3, 500, 500))]
    fn retry_in_range_is_accepted(#[values("plan", "agent")] scope: &str, #[case] retry: Value) {
        check(with_retry(scope, retry)).expect("retry is valid");
    }

    #[rstest]
    #[case::zero_attempts(retry_json(0, 500, 8000), "max_attempts")]
    #[case::eleven_attempts(retry_json(11, 500, 8000), "max_attempts")]
    #[case::zero_base(retry_json(3, 0, 8000), "base_delay_ms")]
    #[case::max_below_base(retry_json(3, 500, 499), "max_delay_ms")]
    fn retry_out_of_range_is_rejected(
        #[values("plan", "agent")] scope: &str,
        #[case] retry: Value,
        #[case] field: &str,
    ) {
        let err = rejection(with_retry(scope, retry));
        assert!(err.contains(field), "{err}");
    }

    #[rstest]
    #[case::agent_over_plan(Some(PLAN_RETRY), Some(AGENT_RETRY), AGENT_RETRY, PLAN_RETRY)]
    #[case::plan_over_default(Some(PLAN_RETRY), None, PLAN_RETRY, PLAN_RETRY)]
    #[case::agent_without_plan(None, Some(AGENT_RETRY), AGENT_RETRY, DEFAULT_RETRY)]
    #[case::built_in_default(None, None, DEFAULT_RETRY, DEFAULT_RETRY)]
    fn resolved_retry_prefers_agent_then_plan_then_default(
        #[case] plan: Option<RetryPolicy>,
        #[case] own: Option<RetryPolicy>,
        #[case] expected_custom: RetryPolicy,
        #[case] expected_plain: RetryPolicy,
    ) {
        let mut custom = agent(&[]);
        if let Some(own) = own {
            custom["retry"] = retry_policy_json(own);
        }
        let mut value = spec(json!({ "custom": custom, "plain": agent(&[]) }), json!({}));
        if let Some(plan) = plan {
            value["retry"] = retry_policy_json(plan);
        }
        let parsed = check(value).expect("valid spec");

        assert_eq!(
            parsed.resolved_retry("custom"),
            expected_custom,
            "retry resolved for agent `custom`"
        );
        assert_eq!(
            parsed.resolved_retry("plain"),
            expected_plain,
            "retry resolved for agent `plain`, which never sets its own"
        );
    }
}

mod declared_effect {
    use super::*;
    use crate::pipeline::DeclaredEffect;
    use crate::tool::ToolEffect;

    #[test]
    fn declared_effect_defaults_to_mutations_and_network() {
        let effect = DeclaredEffect::default();
        assert!(
            matches!(effect, DeclaredEffect::MutationsAndNetwork),
            "{effect:?}"
        );
    }

    #[rstest]
    #[case::read_only("read_only", ToolEffect::ReadOnly)]
    #[case::network("network", ToolEffect::Network)]
    #[case::mutations("mutations", ToolEffect::Mutations)]
    #[case::mutations_and_network("mutations_and_network", ToolEffect::MutationsAndNetwork)]
    fn declared_effect_maps_to_the_tool_effect(#[case] name: &str, #[case] expected: ToolEffect) {
        let declared: DeclaredEffect =
            serde_json::from_value(json!(name)).expect("known effect name");
        assert_eq!(ToolEffect::from(declared), expected);
    }

    #[test]
    fn declared_effect_unknown_name_is_rejected() {
        let server = json!({ "transport": "stdio", "command": ["srv"], "effect": "write" });
        let err = rejection(spec(json!({}), json!({ "srv": server })));
        assert!(err.contains("write"), "{err}");
    }
}

mod mcp_effect {
    use super::*;

    fn server(transport: &str, effect: Option<&str>) -> Value {
        let mut cfg = match transport {
            "stdio" => stdio(),
            "http" => json!({ "transport": "http", "url": "https://mcp.example" }),
            other => unreachable!("unknown transport `{other}`"),
        };
        if let Some(effect) = effect {
            cfg["effect"] = json!(effect);
        }
        cfg
    }

    #[rstest]
    #[case::read_only_without_gates(Some("read_only"), "mcp.srv.*", (false, false), &[])]
    #[case::read_only_concrete_tool(Some("read_only"), "mcp.srv.tool", (false, false), &[])]
    #[case::default_without_gates(None, "mcp.srv.*", (false, false), &[NEEDS_MUTATIONS, NEEDS_NETWORK])]
    #[case::default_with_both_gates(None, "mcp.srv.*", (true, true), &[])]
    #[case::network_without_network(Some("network"), "mcp.srv.tool", (true, false), &[NEEDS_NETWORK])]
    #[case::network_with_network(Some("network"), "mcp.srv.*", (false, true), &[])]
    #[case::mutations_without_mutations(Some("mutations"), "mcp.srv.*", (false, true), &[NEEDS_MUTATIONS])]
    #[case::mutations_with_mutations(Some("mutations"), "mcp.srv.tool", (true, false), &[])]
    #[case::both_without_mutations(Some("mutations_and_network"), "mcp.srv.*", (false, true), &[NEEDS_MUTATIONS])]
    #[case::both_without_network(Some("mutations_and_network"), "mcp.srv.*", (true, false), &[NEEDS_NETWORK])]
    #[case::both_with_both_gates(Some("mutations_and_network"), "mcp.srv.tool", (true, true), &[])]
    fn mcp_effect_is_gated_by_the_declared_class(
        #[values("stdio", "http")] transport: &str,
        #[case] effect: Option<&str>,
        #[case] tool: &str,
        #[case] (mutations, network): (bool, bool),
        #[case] expected: &[&str],
    ) {
        let cfg = agent_with(
            &[tool],
            json!({ "allow_mutations": mutations, "allow_network": network }),
        );
        let result = check(spec(
            json!({ "a": cfg }),
            json!({ "srv": server(transport, effect) }),
        ));
        assert_effect_gates(result, tool, expected);
    }

    #[rstest]
    #[case::ro_is_read_only("ro", "mcp.rw.tool", "mcp.ro.*")]
    #[case::rw_is_read_only("rw", "mcp.ro.*", "mcp.rw.tool")]
    fn mcp_effect_is_looked_up_per_server(
        #[case] read_only_server: &str,
        #[case] denied: &str,
        #[case] granted: &str,
    ) {
        let effect = |name: &str| (name == read_only_server).then_some("read_only");
        let servers = json!({
            "ro": server("stdio", effect("ro")),
            "rw": server("stdio", effect("rw")),
        });
        let cfg = agent(&["mcp.ro.*", "mcp.rw.tool"]);
        let err = rejection(spec(json!({ "a": cfg }), servers));
        assert!(
            err.contains(&format!("`{denied}` {NEEDS_MUTATIONS}")),
            "{err}"
        );
        assert!(!err.contains(&format!("`{granted}`")), "{err}");
    }
}

mod mcp_defaults {
    use super::*;

    #[test]
    fn mcp_defaults_omitted_are_unset() {
        let parsed = check(spec(json!({}), json!({}))).expect("valid spec");
        assert!(parsed.mcp_defaults.is_none());
    }

    #[rstest]
    #[case::empty(json!({}), None)]
    #[case::smallest_timeout(json!({ "call_timeout_secs": 1 }), Some(1))]
    #[case::positive_timeout(json!({ "call_timeout_secs": 5 }), Some(5))]
    fn mcp_defaults_are_accepted(#[case] defaults: Value, #[case] expected_timeout: Option<u64>) {
        let mut value = spec(json!({}), json!({}));
        value["mcp_defaults"] = defaults;
        let parsed = check(value).expect("mcp_defaults are valid");
        let stored = parsed.mcp_defaults.expect("mcp_defaults are set");
        assert_eq!(stored.call_timeout_secs, expected_timeout);
    }

    #[rstest]
    #[case::zero_timeout(
        json!({ "call_timeout_secs": 0 }),
        "`call_timeout_secs` must be greater than zero"
    )]
    #[case::unknown_key(json!({ "startup_timeout_secs": 5 }), "startup_timeout_secs")]
    fn mcp_defaults_invalid_are_rejected(#[case] defaults: Value, #[case] needle: &str) {
        let mut value = spec(json!({}), json!({}));
        value["mcp_defaults"] = defaults;
        let err = rejection(value);
        assert!(
            err.contains("mcp_defaults") && err.contains(needle),
            "{err}"
        );
    }
}

mod root_modes {
    use super::*;

    fn bash_with_roots(roots: Value, sandbox: Option<Value>, unconfined_shell: bool) -> Value {
        let mut patch = json!({
            "roots": roots, "allow_mutations": true, "allow_network": true,
            "unconfined_shell": unconfined_shell,
        });
        if let Some(sandbox) = sandbox {
            patch["sandbox"] = sandbox;
        }
        agent_with(&["Bash"], patch)
    }

    #[rstest]
    #[case::strings(json!(["/work", "/data"]), &[])]
    #[case::rw_object(json!([rw_root("/work")]), &[])]
    #[case::ro_after_rw(json!(["/work", ro_root("/data")]), &[])]
    #[case::ro_first(json!([ro_root("/data"), "/work"]), &["roots[0]", "rw"])]
    #[case::ro_only(json!([ro_root("/data")]), &["roots[0]", "rw"])]
    #[case::ro_nested_in_rw(json!(["/work", ro_root("/work/vendor")]), &[])]
    #[case::object_without_mode(
        json!(["/work", { "path": "/data" }]), &["agents.a.policy.roots.1"]
    )]
    #[case::unknown_key(
        json!(["/work", { "path": "/data", "mode": "ro", "writable": false }]),
        &["writable"]
    )]
    #[case::unknown_mode(
        json!(["/work", { "path": "/data", "mode": "write_only" }]), &["write_only"]
    )]
    #[case::parent_dir_in_ro(
        json!(["/work", ro_root("/data/../etc")]), &["contains `..`"]
    )]
    fn root_modes_are_validated(#[case] roots: Value, #[case] rejected_for: &[&str]) {
        let cfg = agent_with(&["Read"], json!({ "roots": roots }));
        assert_outcome(check(spec(json!({ "a": cfg }), json!({}))), rejected_for);
    }

    #[rstest]
    #[case::no_sandbox(None, false, &["`a`", "`sandbox`"])]
    #[case::no_sandbox_unconfined(None, true, &["`a`", "`sandbox`"])]
    #[case::rw_in_rw_root(Some(json!({ "rw": ["/work/out"], "network": false })), false, &[])]
    #[case::no_rw(Some(json!({ "ro": ["/opt"], "network": false })), false, &[])]
    #[case::rw_in_ro_root(
        Some(json!({ "rw": ["/data/out"], "network": false })), false, &["/data/out", "`rw` root"]
    )]
    #[case::unconfined_rw_in_ro_root(
        Some(json!({ "rw": ["/data/out"], "network": false })), true, &["/data/out", "`rw` root"]
    )]
    #[case::relative_rw(
        Some(json!({ "rw": ["out"], "network": false })), false, &["`rw` root"]
    )]
    fn ro_root_bash_needs_a_sandbox_writing_only_to_rw_roots(
        #[case] sandbox: Option<Value>,
        #[case] unconfined_shell: bool,
        #[case] rejected_for: &[&str],
    ) {
        let cfg = bash_with_roots(
            json!(["/work", ro_root("/data")]),
            sandbox,
            unconfined_shell,
        );
        assert_outcome(check(spec(json!({ "a": cfg }), json!({}))), rejected_for);
    }

    // An `rw` root may hold an `ro` root; the sandbox must not reopen it for writing.
    #[rstest]
    #[case::beside_ro(Some(json!({ "rw": ["/work/src"], "network": false })), &[])]
    #[case::no_rw(Some(json!({ "ro": ["/opt"], "network": false })), &[])]
    #[case::containing_ro(
        Some(json!({ "rw": ["/work"], "network": false })), &["`/work`", "`/work/vendor`"]
    )]
    #[case::equal_to_ro(
        Some(json!({ "rw": ["/work/vendor"], "network": false })), &["`/work/vendor`"]
    )]
    #[case::under_ro(
        Some(json!({ "rw": ["/work/vendor/x"], "network": false })),
        &["`/work/vendor/x`", "`/work/vendor`"]
    )]
    fn nested_ro_root_is_closed_to_bash_sandbox_writes(
        #[case] sandbox: Option<Value>,
        #[case] rejected_for: &[&str],
    ) {
        let cfg = bash_with_roots(json!(["/work", ro_root("/work/vendor")]), sandbox, false);
        assert_outcome(check(spec(json!({ "a": cfg }), json!({}))), rejected_for);
    }

    #[test]
    fn rw_only_roots_all_cover_the_bash_sandbox() {
        let sandbox = json!({ "rw": ["/data/out"], "network": false });
        let cfg = bash_with_roots(json!(["/work", "/data"]), Some(sandbox), false);
        check(spec(json!({ "a": cfg }), json!({}))).expect("every root is rw, so /data covers it");
    }
}

mod search_policy {
    use super::*;

    #[rstest]
    #[case::omitted(None, &[])]
    #[case::empty(Some(json!({})), &[])]
    #[case::hidden(Some(json!({ "hidden": true })), &[])]
    #[case::ignore_off(Some(json!({ "respect_ignore": false })), &[])]
    #[case::both(Some(json!({ "hidden": true, "respect_ignore": false })), &[])]
    #[case::unknown_key(Some(json!({ "follow_links": true })), &["follow_links"])]
    #[case::wrong_type(Some(json!({ "hidden": "yes" })), &["search.hidden"])]
    fn search_policy_is_validated(#[case] search: Option<Value>, #[case] rejected_for: &[&str]) {
        let mut patch = json!({ "roots": ["/work"] });
        if let Some(search) = search {
            patch["search"] = search;
        }
        let cfg = agent_with(&["Grep", "Glob"], patch);
        assert_outcome(check(spec(json!({ "a": cfg }), json!({}))), rejected_for);
    }
}

mod bash_env {
    use super::*;

    /// Fixed failure messages and a scrubbed error below, so no failure ever prints it.
    const VALUE_CANARY: &str = "bash-env-value-canary-5t1z";

    fn bash_env_agent(bash_env: Value, sandbox: bool) -> Value {
        let mut patch =
            json!({ "allow_mutations": true, "allow_network": true, "bash_env": bash_env });
        if sandbox {
            patch["sandbox"] = json!({ "network": false });
        }
        agent_with(&["Bash"], patch)
    }

    fn check_bash_env(bash_env: Value, sandbox: bool) -> Result<PipelineSpec, String> {
        check(spec(
            json!({ "a": bash_env_agent(bash_env, sandbox) }),
            json!({}),
        ))
    }

    #[rstest]
    #[case::empty(json!({}), false, &[])]
    #[case::set_plain(json!({ "set": { "MODE": "fast" } }), false, &[])]
    #[case::pass_plain(json!({ "pass": ["HOME", "PATH"] }), false, &[])]
    #[case::path_with_sandbox(json!({ "set": { "PATH": "/opt/bin" } }), true, &[])]
    #[case::path_without_sandbox(
        json!({ "set": { "PATH": "/opt/bin" } }), false, &["PATH", "sandbox"]
    )]
    #[case::dyld_in_set(
        json!({ "set": { "DYLD_INSERT_LIBRARIES": "/tmp/x.dylib" } }), false,
        &["DYLD_INSERT_LIBRARIES", "loader"]
    )]
    #[case::ld_in_pass(json!({ "pass": ["LD_PRELOAD"] }), false, &["LD_PRELOAD", "loader"])]
    #[case::dyld_in_pass(
        json!({ "pass": ["DYLD_LIBRARY_PATH"] }), false, &["DYLD_LIBRARY_PATH", "loader"]
    )]
    #[case::empty_in_set(json!({ "set": { "": "x" } }), false, &["bash_env.set", "name"])]
    #[case::empty_in_pass(json!({ "pass": [""] }), false, &["bash_env.pass", "name"])]
    #[case::equals_in_set(
        json!({ "set": { "A=B": "x" } }), false, &["bash_env.set", "A=B", "name"]
    )]
    #[case::equals_in_pass(
        json!({ "pass": ["HOME", "A=B"] }), false, &["bash_env.pass", "A=B", "name"]
    )]
    #[case::nul_in_set(json!({ "set": { "A\u{0}B": "x" } }), false, &["bash_env.set", "name"])]
    #[case::nul_in_pass(json!({ "pass": ["A\u{0}B"] }), false, &["bash_env.pass", "name"])]
    #[case::unknown_key(json!({ "inherit": true }), false, &["inherit"])]
    fn bash_env_names_are_checked(
        #[case] bash_env: Value,
        #[case] sandbox: bool,
        #[case] rejected_for: &[&str],
    ) {
        assert_outcome(check_bash_env(bash_env, sandbox), rejected_for);
    }

    // `LD_`/`DYLD_` are case-sensitive prefixes and `PATH` an exact name, not substrings.
    #[rstest]
    fn bash_env_boundary_names_need_no_sandbox(
        #[values("BUILD_DIR", "LDFLAGS", "OLD_VAR", "PYTHONPATH", "PATHEXT")] name: &str,
        #[values(true, false)] in_set: bool,
    ) {
        let bash_env = if in_set {
            json!({ "set": { name: "x" } })
        } else {
            json!({ "pass": [name] })
        };
        assert_outcome(check_bash_env(bash_env, false), &[]);
    }

    #[rstest]
    #[case::ld_preload("LD_PRELOAD", VALUE_CANARY.to_string(), &["LD_PRELOAD", "loader"])]
    #[case::nul_value("MODE", format!("{VALUE_CANARY}\u{0}"), &["bash_env", "MODE"])]
    fn bash_env_set_rejection_does_not_echo_the_value(
        #[case] name: &str,
        #[case] value: String,
        #[case] rejected_for: &[&str],
    ) {
        let Err(err) = check_bash_env(json!({ "set": { name: value } }), false) else {
            panic!("accepted, expected a rejection naming {rejected_for:?}");
        };
        let scrubbed = err.replace(VALUE_CANARY, "<value>");
        assert!(
            !err.contains(VALUE_CANARY),
            "the error echoes the value: {scrubbed}"
        );
        for needle in rejected_for {
            assert!(
                scrubbed.contains(needle),
                "missing `{needle}` in {scrubbed}"
            );
        }
    }
}

mod command_tool {
    use super::*;

    fn closed_sandbox() -> Option<Value> {
        Some(json!({ "network": false }))
    }

    fn read_only() -> Value {
        json!({ "description": "Run the linter", "effect": "read_only" })
    }

    fn permissive(tools: &[&str]) -> Value {
        agent_with(
            tools,
            json!({ "allow_mutations": true, "allow_network": true }),
        )
    }

    fn with_commands(agents: Value, commands: Value) -> Value {
        let mut value = spec(agents, json!({}));
        value["commands"] = commands;
        value
    }

    fn lint(tool: Value, sandbox: Option<Value>) -> Value {
        let mut cmd = json!({ "argv": ["lint"], "tool": tool });
        if let Some(sandbox) = sandbox {
            cmd["sandbox"] = sandbox;
        }
        cmd
    }

    #[rstest]
    #[case::read_only_closed(read_only(), closed_sandbox(), &[])]
    #[case::read_only_empty_rw(read_only(), Some(json!({ "rw": [], "network": false })), &[])]
    #[case::read_only_ro_paths(
        read_only(), Some(json!({ "ro": ["/opt/lint"], "network": false })), &[]
    )]
    #[case::read_only_no_sandbox(read_only(), None, &["read_only", "sandbox"])]
    #[case::read_only_networked(
        read_only(), Some(json!({ "network": true })), &["read_only", "sandbox"]
    )]
    #[case::read_only_rw(
        read_only(), Some(json!({ "rw": ["/work/out"], "network": false })),
        &["read_only", "sandbox"]
    )]
    #[case::read_only_ro_and_rw(
        read_only(), Some(json!({ "ro": ["/opt/lint"], "rw": ["/work/out"], "network": false })),
        &["read_only", "sandbox"]
    )]
    #[case::default_effect(json!({ "description": "Run the linter" }), None, &[])]
    #[case::mutations_with_args(
        json!({ "description": "Fix lints", "effect": "mutations", "allow_args": true }), None, &[]
    )]
    #[case::empty_description(json!({ "description": "" }), None, &["description"])]
    #[case::blank_description(json!({ "description": " \t " }), None, &["description"])]
    #[case::missing_description(
        json!({ "effect": "read_only" }), closed_sandbox(), &["description"]
    )]
    #[case::unknown_effect(
        json!({ "description": "x", "effect": "write_only" }), None, &["write_only"]
    )]
    #[case::unknown_key(json!({ "description": "x", "args_schema": {} }), None, &["args_schema"])]
    fn command_tool_is_validated(
        #[case] tool: Value,
        #[case] sandbox: Option<Value>,
        #[case] rejected_for: &[&str],
    ) {
        let value = with_commands(json!({}), json!({ "run": lint(tool, sandbox) }));
        assert_outcome(check(value), rejected_for);
    }

    #[rstest]
    #[case::read_only_no_gates(Some("read_only"), (false, false), &[])]
    #[case::mutations_granted(Some("mutations"), (true, false), &[])]
    #[case::default_both_gates(None, (true, true), &[])]
    #[case::mutations_denied(Some("mutations"), (false, true), &[NEEDS_MUTATIONS])]
    #[case::network_denied(Some("network"), (true, false), &[NEEDS_NETWORK])]
    #[case::default_no_gates(None, (false, false), &[NEEDS_MUTATIONS, NEEDS_NETWORK])]
    fn command_tool_effect_is_gated_by_the_agent(
        #[case] effect: Option<&str>,
        #[case] (mutations, network): (bool, bool),
        #[case] expected: &[&str],
    ) {
        let mut tool = json!({ "description": "Run the linter" });
        if let Some(effect) = effect {
            tool["effect"] = json!(effect);
        }
        let cfg = agent_with(
            &["cmd.lint"],
            json!({ "allow_mutations": mutations, "allow_network": network }),
        );
        let value = with_commands(
            json!({ "a": cfg }),
            json!({ "lint": lint(tool, closed_sandbox()) }),
        );
        assert_effect_gates(check(value), "cmd.lint", expected);
    }

    #[test]
    fn command_tool_reference_needs_the_tool_block() {
        let value = with_commands(
            json!({ "a": permissive(&["cmd.x"]) }),
            json!({ "x": { "argv": ["x"] } }),
        );
        let err = rejection(value);
        assert!(err.contains("cmd.x") && err.contains("`tool`"), "{err}");
        assert!(
            !err.contains("is not a known builtin"),
            "a declared command gets its own diagnosis: {err}"
        );
    }

    #[test]
    fn command_tool_reference_to_an_undeclared_command_is_rejected() {
        let value = with_commands(
            json!({ "a": permissive(&["cmd.ghost"]) }),
            json!({ "lint": { "argv": ["lint"] } }),
        );
        let err = rejection(value);
        assert!(
            err.contains("cmd.ghost") && err.contains("`ghost`"),
            "{err}"
        );
    }

    #[test]
    fn command_tool_is_named_in_the_unknown_tool_message() {
        let err = rejection(spec(json!({ "a": permissive(&["Teleport"]) }), json!({})));
        assert!(
            err.contains("not a known builtin") && err.contains("cmd."),
            "{err}"
        );
    }
}

mod callback_tool {
    use super::*;

    fn lookup() -> Value {
        json!({
            "description": "Look a user up by name.",
            "input_schema": { "type": "object", "properties": { "q": { "type": "string" } } },
            "effect": "read_only",
        })
    }

    fn with_callbacks(agents: Value, callback_tools: Value) -> Value {
        let mut value = spec(agents, json!({}));
        value["callback_tools"] = callback_tools;
        value
    }

    #[test]
    fn callback_tools_plan_validates_and_keeps_the_declaration() {
        let value = with_callbacks(
            json!({ "a": agent(&["callback.lookup"]) }),
            json!({ "lookup": lookup() }),
        );

        let parsed = check(value).expect("a declared, read-only callback tool is accepted");

        // Read back through serde so the parsed shape, not just acceptance, is checked.
        let round_trip = serde_json::to_value(&parsed).expect("spec serializes");
        assert_eq!(round_trip["callback_tools"], json!({ "lookup": lookup() }));
    }

    #[rstest]
    #[case::with_timeout(json!({ "timeout_secs": 5 }), &[])]
    #[case::empty_description(json!({ "description": "" }), &["callback_tools", "description"])]
    #[case::blank_description(json!({ "description": " \t " }), &["description"])]
    #[case::string_schema(json!({ "input_schema": "object" }), &["input_schema"])]
    #[case::array_schema(json!({ "input_schema": [] }), &["input_schema"])]
    #[case::zero_timeout(json!({ "timeout_secs": 0 }), &["timeout_secs"])]
    #[case::unknown_effect(json!({ "effect": "write_only" }), &["write_only"])]
    #[case::unknown_key(json!({ "args_schema": {} }), &["args_schema"])]
    fn callback_tool_is_validated(#[case] patch: Value, #[case] rejected_for: &[&str]) {
        let mut tool = lookup();
        for (key, value) in patch.as_object().expect("patch is an object") {
            tool[key] = value.clone();
        }
        let value = with_callbacks(json!({}), json!({ "lookup": tool }));
        assert_outcome(check(value), rejected_for);
    }

    #[rstest]
    #[case::underscore_and_digit("lookup_2", true)]
    #[case::hyphen("look-up", true)]
    #[case::space("a b", false)]
    #[case::dot("a.b", false)]
    #[case::empty("", false)]
    #[case::non_ascii("é", false)]
    fn callback_tool_name_is_validated(#[case] name: &str, #[case] accepted: bool) {
        let value = with_callbacks(json!({}), json!({ name: lookup() }));
        let result = check(value);
        if accepted {
            result.unwrap_or_else(|err| panic!("`{name}` is a valid callback tool name: {err}"));
            return;
        }
        let err = result.expect_err("an invalid callback tool name is rejected");
        assert!(
            !err.contains("was unexpected"),
            "the key itself is diagnosed: {err}"
        );
        let names_key = !name.is_empty() && err.contains(&format!("`{name}`"));
        let says_invalid = ["invalid", "not a valid", "empty"]
            .iter()
            .any(|word| err.contains(word));
        assert!(
            err.contains("callback_tools") && (names_key || says_invalid),
            "{err}"
        );
    }

    #[rstest]
    #[case::read_only_no_gates("read_only", (false, false), &[])]
    #[case::mutations_granted("mutations", (true, false), &[])]
    #[case::mutations_denied("mutations", (false, true), &[NEEDS_MUTATIONS])]
    #[case::network_denied("network", (true, false), &[NEEDS_NETWORK])]
    #[case::both_denied("mutations_and_network", (false, false), &[NEEDS_MUTATIONS, NEEDS_NETWORK])]
    fn callback_tool_effect_is_gated_by_the_agent(
        #[case] effect: &str,
        #[case] (mutations, network): (bool, bool),
        #[case] expected: &[&str],
    ) {
        let mut tool = lookup();
        tool["effect"] = json!(effect);
        let cfg = agent_with(
            &["callback.lookup"],
            json!({ "allow_mutations": mutations, "allow_network": network }),
        );
        let value = with_callbacks(json!({ "a": cfg }), json!({ "lookup": tool }));
        assert_effect_gates(check(value), "callback.lookup", expected);
    }

    #[test]
    fn callback_tool_reference_to_an_undeclared_tool_is_rejected() {
        let value = with_callbacks(
            json!({ "a": agent(&["callback.ghost"]) }),
            json!({ "lookup": lookup() }),
        );
        let err = rejection(value);
        assert!(
            err.contains("callback.ghost") && err.contains("`ghost`"),
            "{err}"
        );
        assert!(
            !err.contains("is not a known builtin"),
            "a callback reference gets its own diagnosis: {err}"
        );
    }

    #[test]
    fn callback_tool_reference_without_any_callback_tools_is_rejected() {
        let err = rejection(spec(json!({ "a": agent(&["callback.lookup"]) }), json!({})));
        assert!(
            err.contains("callback.lookup") && err.contains("`lookup`"),
            "{err}"
        );
    }

    #[test]
    fn callback_tool_is_named_in_the_unknown_tool_message() {
        let err = rejection(spec(json!({ "a": agent(&["Teleport"]) }), json!({})));
        assert!(
            err.contains("not a known builtin") && err.contains("callback.<name>"),
            "{err}"
        );
    }
}

mod custom_providers {
    use super::*;
    use crate::llm::ProviderDescriptor;
    use crate::pipeline::ValidationOptions;

    const BUILTIN_REJECTION: &str =
        "agent `a`: unknown provider `mycorp`; known: openai, anthropic, ollama, openrouter";

    fn with_mycorp() -> ValidationOptions {
        ValidationOptions::default().with_provider(ProviderDescriptor::custom("mycorp"))
    }

    fn agent_on(provider: &str, model: &str, effort: Option<&str>) -> Value {
        let mut cfg = agent(&[]);
        cfg["provider"] = json!(provider);
        cfg["model"] = json!(model);
        if let Some(effort) = effort {
            cfg["effort"] = json!(effort);
        }
        cfg
    }

    fn plan_on(provider: &str, model: &str, effort: Option<&str>) -> Value {
        spec(json!({ "a": agent_on(provider, model, effort) }), json!({}))
    }

    fn check_with(value: Value, options: &ValidationOptions) -> Result<PipelineSpec, String> {
        PipelineSpec::from_plan_value_with(value, &[], options).map_err(|e| e.to_string())
    }

    #[test]
    fn registered_custom_provider_is_accepted_from_the_plan() {
        let spec = check_with(plan_on("mycorp", "house-model", None), &with_mycorp())
            .expect("a registered custom provider validates");

        assert_eq!(spec.agents["a"].provider, "mycorp");
    }

    #[test]
    fn registered_custom_provider_passes_validate_with_but_not_the_default_validate() {
        let spec = check_with(plan_on("mycorp", "house-model", None), &with_mycorp())
            .expect("a registered custom provider validates");

        spec.validate_with(&with_mycorp())
            .expect("the same options accept it again");
        let err = spec
            .validate()
            .expect_err("default options know only the built-ins")
            .to_string();
        assert!(err.contains(BUILTIN_REJECTION), "{err}");
    }

    #[test]
    fn unregistered_typo_is_rejected_listing_builtins_then_custom_names() {
        let err = check_with(plan_on("mycrop", "house-model", None), &with_mycorp())
            .expect_err("a typo of a registered name stays unknown");

        assert!(
            err.contains(
                "agent `a`: unknown provider `mycrop`; known: openai, anthropic, ollama, openrouter, mycorp"
            ),
            "{err}"
        );
    }

    #[test]
    fn default_from_plan_value_still_rejects_a_custom_provider_with_the_unchanged_message() {
        let err = rejection(plan_on("mycorp", "house-model", None));

        assert!(err.contains(BUILTIN_REJECTION), "{err}");
    }

    #[test]
    fn default_options_match_the_default_entry_points() {
        let err = check_with(
            plan_on("mycorp", "house-model", None),
            &ValidationOptions::default(),
        )
        .expect_err("default options register nothing");

        assert!(err.contains(BUILTIN_REJECTION), "{err}");
        check_with(
            plan_on("openai", "gpt-5", None),
            &ValidationOptions::default(),
        )
        .expect("built-ins need no registration");
    }

    #[rstest]
    #[case::max_suffix("house-model-max")]
    #[case::none_suffix("house-model-None")]
    fn custom_provider_never_triggers_the_legacy_effort_suffix_check(#[case] model: &str) {
        let spec = check_with(plan_on("mycorp", model, Some("LOW")), &with_mycorp())
            .expect("custom providers have no legacy suffixes");

        assert_eq!(spec.agents["a"].model, model);
    }

    #[test]
    fn custom_descriptor_named_like_a_builtin_keeps_the_builtin_suffix_check() {
        let options =
            ValidationOptions::default().with_provider(ProviderDescriptor::custom("openai"));

        let err = check_with(plan_on("openai", "gpt-5-max", Some("LOW")), &options)
            .expect_err("the built-in openai entry wins over a same-named custom one");

        assert!(err.contains("model effort suffix"), "{err}");
    }
}

#[test]
fn u11_repeated_allowed_tool_is_rejected() {
    let plan = spec(json!({"a":agent(&["SetState", "SetState"])}), json!({}));
    let mut plan = plan;
    plan["agents"]["a"]["policy"]["allow_context_writes"] = json!(true);
    let err = rejection(plan);
    assert!(
        err.contains("SetState") && err.contains("allowed_tools"),
        "{err}"
    );
}

#[rstest]
#[case::agent(0)]
#[case::child(1)]
#[case::grandchild(2)]
fn u11_command_mounts_respect_roots_at_each_depth(#[case] hops: usize) {
    let temp = tempfile::tempdir().expect("temporary roots");
    let ro = temp.path().join("vendor");
    let nested = ro.join("fixtures");
    let sibling = temp.path().join("vendor-sibling");
    std::fs::create_dir_all(&nested).expect("nested read-only fixture");
    std::fs::create_dir(&sibling).expect("sibling fixture");
    let names = ["root", "middle", "leaf"];
    let mut agents = json!({});
    for level in 0..=hops {
        let tool = names
            .get(level + 1)
            .filter(|_| level < hops)
            .map_or_else(|| "cmd.check".to_owned(), |next| format!("subagent.{next}"));
        agents[names[level]] = agent_with(
            &[&tool],
            json!({"allow_mutations":true,"max_subagent_depth":hops-level}),
        );
    }
    agents["root"]["policy"]["roots"] = json!([temp.path(), {"path":ro,"mode":"ro"}]);

    let plan_for = |sandbox: Option<Value>| {
        let mut value = spec(agents.clone(), json!({}));
        let mut command = json!({
            "argv":["true"],
            "tool":{"description":"Check a fixture.","effect":"mutations"}
        });
        if let Some(sandbox) = sandbox {
            command["sandbox"] = sandbox;
        }
        value["commands"] = json!({"check":command});
        value
    };
    let closed = |mounts: &[&std::path::Path]| json!({"network":false,"rw":mounts});
    for mounts in [&[][..], &[sibling.as_path()][..]] {
        check(plan_for(Some(closed(mounts)))).expect("disjoint mounts are allowed");
    }
    for sandbox in [
        None,
        Some(closed(&[temp.path()])),
        Some(closed(&[&ro])),
        Some(closed(&[&nested])),
    ] {
        let err = rejection(plan_for(sandbox));
        assert!(err.contains("cmd.check") && err.contains("vendor"), "{err}");
    }
}

// U11 grouped repair 1 test region
#[rstest]
#[case::direct(0)]
#[case::transitive(2)]
fn repair_u11_workspace_deferral_keeps_known_overlaps(#[case] hops: usize) {
    let temp = tempfile::tempdir().expect("roots outside the process workspace");
    let root = temp.path().join("read-only");
    std::fs::create_dir(&root).expect("read-only root");
    let cwd = std::env::current_dir().expect("process workspace");
    let names = ["root", "middle", "leaf"];
    let mut agents = json!({});
    for level in 0..=hops {
        let tool = if level == hops {
            "cmd.local".to_owned()
        } else {
            format!("subagent.{}", names[level + 1])
        };
        agents[names[level]] = agent_with(
            &[&tool],
            json!({"max_subagent_depth": hops - level, "allow_mutations": true}),
        );
    }
    agents["root"]["policy"]["roots"] = json!([temp.path(), {"path":root, "mode":"ro"}]);
    let mut plan = spec(agents, json!({}));
    plan["commands"]["local"] = json!({
        "argv": ["unused"],
        "sandbox": {"rw": [&cwd], "network": false},
        "tool": {"description": "Local fixture", "effect": "mutations"}
    });
    check(plan.clone()).expect("the initial mount does not overlap");
    plan["commands"]["local"]["sandbox"]["rw"] = json!([cwd, root]);

    let err = rejection(plan);
    assert!(
        err.contains("cmd.local") && err.contains("overlaps"),
        "{err}"
    );
    assert!(
        err.contains(root.to_str().expect("fixture path is UTF-8")),
        "{err}"
    );
    if hops > 0 {
        assert!(err.contains("leaf") && err.contains("root"), "{err}");
    }
}
// End U11 grouped repair 1 test region

#[rstest]
#[case::selector_identity("mcp.srv.*", false)]
#[case::selector_wire_alias("mcp_srv_*", false)]
#[case::concrete_identity("mcp.srv.lookup", true)]
#[case::concrete_wire_alias("mcp_srv_lookup", true)]
fn repair2_mcp_selectors_have_no_concrete_identity(#[case] custom: &str, #[case] concrete: bool) {
    use crate::pipeline::ValidationOptions;
    use crate::tool::{ToolDescriptor, ToolEffects};

    let selection = if concrete {
        "mcp.srv.lookup"
    } else {
        "mcp.srv.*"
    };
    let mut tools = vec![selection];
    if custom != selection {
        tools.push(custom);
    }
    let cfg = agent_with(
        &tools,
        json!({"allow_mutations": true, "allow_network": true}),
    );
    let plan = spec(json!({"a": cfg}), json!({"srv": stdio()}));
    let options = ValidationOptions::default().with_tool(ToolDescriptor {
        name: custom.into(),
        effects: ToolEffects::default(),
        requires_jail: false,
    });

    let result = PipelineSpec::from_plan_value_with(plan, &[], &options);
    if concrete {
        let err = result
            .expect_err("concrete collisions fail static validation")
            .to_string();
        assert!(err.contains(selection) && err.contains(custom), "{err}");
    } else {
        let validated = result.expect("selectors expand at discovery and have no concrete alias");
        assert!(validated.referenced_mcp_servers().contains("srv"));
        validated
            .validate_with(&options)
            .expect("explicit validation agrees");
    }
}

#[rstest]
#[case::direct(0)]
#[case::transitive(2)]
fn repair2_a_workspace_cannot_move_a_mount_out_of_the_filesystem_root(#[case] hops: usize) {
    let cwd = std::env::current_dir().expect("a process workspace");
    let filesystem_root = cwd.ancestors().last().expect("the filesystem root");
    let writable = tempfile::tempdir().expect("a writable fixture");
    let names = ["root", "middle", "leaf"];
    let mut agents = json!({});
    for level in 0..=hops {
        let tool = if level == hops {
            "cmd.local".to_owned()
        } else {
            format!("subagent.{}", names[level + 1])
        };
        agents[names[level]] = agent_with(
            &[&tool],
            json!({"max_subagent_depth": hops - level, "allow_mutations": true}),
        );
    }
    agents["root"]["policy"]["roots"] = json!([
        writable.path(), {"path":filesystem_root,"mode":"ro"}
    ]);
    let mut plan = spec(agents, json!({}));
    plan["commands"]["local"] = json!({
        "argv": ["unused"],
        "sandbox": {"rw": [&cwd], "network": false},
        "tool": {"description": "Local fixture", "effect": "mutations"}
    });

    let err = rejection(plan);
    assert!(
        err.contains("cmd.local") && err.contains("overlaps") && err.contains("`root`"),
        "{err}"
    );
    if hops > 0 {
        assert!(err.contains("`leaf`"), "{err}");
    }
}

mod workflow {
    use super::*;
    use crate::error::PipelineError;
    use crate::pipeline::ValidationOptions;

    const WORKFLOW_RULE: &str = "workflow must be 1-128 characters of A-Z a-z 0-9 . _ : / -";

    fn plan_with(workflow: Value) -> Value {
        let mut plan = spec(json!({ "a": agent(&[]) }), json!({}));
        plan["workflow"] = workflow;
        plan
    }

    #[test]
    fn workflow_accepts_valid_names() {
        for name in ["release/v3:build-1.0_a".to_owned(), "a".repeat(128)] {
            let spec = check(plan_with(json!(name))).expect("valid workflow name");
            let value = spec.to_plan_value().expect("plan value");
            assert_eq!(value["workflow"], json!(name));
            check(value).expect("round trip validates");
        }

        let spec = check(plan_with(Value::Null)).expect("null means absent");
        let value = spec.to_plan_value().expect("plan value");
        assert!(value.get("workflow").is_none(), "{value}");
    }

    #[test]
    fn workflow_rejects_invalid_names_without_echoing() {
        for name in [
            String::new(),
            "a".repeat(129),
            "bad name".into(),
            "é".into(),
        ] {
            let error = PipelineSpec::from_plan_value(plan_with(json!(name)), &[])
                .expect_err("invalid workflow name");
            assert!(matches!(error, PipelineError::Validation(_)), "{error:?}");
            let text = error.to_string();
            assert!(text.contains(WORKFLOW_RULE), "{text}");
            if !name.is_empty() {
                assert!(!text.contains(&name), "{text}");
            }
        }
    }

    #[test]
    fn workflow_type_errors_never_echo_the_value() {
        let options = [
            ValidationOptions::default(),
            ValidationOptions::default().with_masked_schema_errors(),
        ];
        for options in &options {
            for value in [json!(917_531), json!({ "k": "canary-flow" })] {
                let error = PipelineSpec::from_plan_value_with(plan_with(value), &[], options)
                    .expect_err("workflow must be a string");
                assert!(matches!(error, PipelineError::Validation(_)), "{error:?}");
                let text = error.to_string();
                assert!(
                    text.contains("workflow") && text.contains("is not of type"),
                    "{text}"
                );
                assert!(
                    !text.contains("917531") && !text.contains("canary-flow"),
                    "{text}"
                );
            }
        }
    }

    #[cfg(feature = "script")]
    #[test]
    fn workflow_does_not_change_policy_digest() {
        use crate::execution::TapeHeader;

        let mut plain = spec(json!({ "a": agent(&[]) }), json!({}));
        plain["middleware"]["pii"] = json!({
            "recognizers": [{ "kind": "email", "id": "contact", "action": "redact" }]
        });
        let mut named = plain.clone();
        named["workflow"] = json!("w");

        let plain = TapeHeader::policy_digest(&check(plain).expect("plain plan"));
        let named = TapeHeader::policy_digest(&check(named).expect("named plan"));

        assert!(plain.is_some(), "pii makes a digest");
        assert_eq!(plain, named);
    }
}
