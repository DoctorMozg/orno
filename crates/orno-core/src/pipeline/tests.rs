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

fn stdio() -> Value {
    json!({ "transport": "stdio", "command": ["srv"] })
}

fn check(value: Value) -> Result<PipelineSpec, String> {
    PipelineSpec::from_plan_value(value, &[]).map_err(|e| e.to_string())
}

fn rejection(value: Value) -> String {
    check(value).expect_err("spec must be rejected")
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

    #[test]
    fn command_env_literal_with_credential_key_is_included() {
        let commands = json!({ "c": { "argv": ["true"], "env": { "NPM_TOKEN": "npm_x" } } });
        assert_eq!(credentials_of(json!({}), commands), ["npm_x"]);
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
