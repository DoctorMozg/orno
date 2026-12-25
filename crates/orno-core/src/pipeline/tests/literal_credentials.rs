//! Credentials written into the plan as plain text.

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
