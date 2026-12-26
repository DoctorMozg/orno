use std::collections::BTreeMap;

use super::*;

#[test]
fn debug_hides_every_credential_value() {
    let cfg = McpHttpConfig {
        url: "https://mcp.example".to_string(),
        auth: Some(McpAuthConfig::Basic {
            user: "bob".to_string(),
            password: "pw-secret".into(),
        }),
        headers: BTreeMap::from([("Authorization".to_string(), "Bearer hdr-secret".into())]),
        call_timeout_secs: None,
        startup_timeout_secs: None,
        effect: DeclaredEffect::default(),
    };
    let stdio = McpStdioConfig {
        command: vec!["srv".to_string()],
        env: BTreeMap::from([("TOKEN".to_string(), "env-secret".into())]),
        call_timeout_secs: None,
        startup_timeout_secs: None,
        effect: DeclaredEffect::default(),
    };
    let bearer = McpAuthConfig::Bearer {
        token: "tok-secret".into(),
    };
    let agent: AgentConfig = serde_json::from_value(serde_json::json!({
        "model": "m",
        "provider": "openai",
        "base_url": "https://proxy.example",
        "headers": { "X-Key": "agent-hdr-secret" },
        "policy": {
            "max_iterations": 1, "max_total_tokens": 1, "max_tool_calls": 0,
            "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false,
            "max_parse_retries": 0
        }
    }))
    .expect("minimal agent parses");
    let out = format!("{cfg:?} {stdio:?} {bearer:?} {agent:?}");
    assert!(out.contains("X-Key"), "header names stay visible: {out}");
    for leaked in [
        "pw-secret",
        "hdr-secret",
        "env-secret",
        "tok-secret",
        "agent-hdr-secret",
    ] {
        assert!(!out.contains(leaked), "{leaked} leaked: {out}");
    }
    assert!(out.contains("<redacted>"));
    assert!(out.contains("Authorization"));
}

#[test]
fn debug_hides_oauth_credentials_but_keeps_the_client_id() {
    let secret = McpAuthConfig::OauthClientSecret {
        client_id: "client-visible".to_string(),
        client_secret: "oauth-secret".into(),
        scopes: vec![],
        resource: None,
    };
    let jwt = McpAuthConfig::OauthPrivateKeyJwt {
        client_id: "jwt-client-visible".to_string(),
        private_key: "pem-secret".into(),
        algorithm: JwtAlgorithm::Es256,
        audience: None,
        scopes: vec![],
        resource: None,
    };
    let out = format!("{secret:?} {jwt:?}");
    assert!(
        out.contains("client-visible") && out.contains("Es256"),
        "{out}"
    );
    for leaked in ["oauth-secret", "pem-secret"] {
        assert!(!out.contains(leaked), "{leaked} leaked: {out}");
    }
}
