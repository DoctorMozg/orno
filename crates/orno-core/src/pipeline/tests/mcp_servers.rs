//! MCP server declarations and the tool names that refer to them.

use super::*;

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
