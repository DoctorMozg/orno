//! Secret handles: where they are allowed and how they resolve.

use super::*;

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
