//! The effect an MCP server declares.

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
