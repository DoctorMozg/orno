//! Credentials masked in printed plans.

use super::*;

fn legacy_credential_spec() -> Value {
    let mut worker = agent("openai", &strict_policy());
    worker["headers"] = json!({ "Authorization": "policy" });
    worker["price"] = json!({ "input_usd_per_mtok": 1.0, "output_usd_per_mtok": 2.0 });
    worker["system"] = json!("keep ordinary text, mask stdio-canary and bearer-canary");
    worker["model"] = json!("model-literal-token-canary");
    worker["allowed_tools"] = json!(["mcp.repo.literal-token-canary", "mcp.repo.stdio-canary"]);
    worker["policy"]["max_tool_calls"] = json!(2);
    worker["policy"]["allow_mutations"] = json!(true);
    worker["policy"]["allow_network"] = json!(true);
    worker["policy"]["roots"] = json!(["/tmp/declared-root"]);
    worker["output_schema"] = json!({ "type": "object", "x-stdio-canary": "stdio-canary" });
    json!({
        "budget": budget(),
        "agents": { "worker": worker },
        "commands": { "inspect": {
            "argv": ["unused", "bound-secret-canary", "literal-token-canary", "declared-key-canary", "http-canary", "password-canary", "second-literal-canary"],
            "env": {
                "MODE": "read-only", "API_TOKEN": "literal-token-canary", "DECLARED": "declared-key-canary",
                "VALUE": "bound-secret-canary", "HANDLE": { "$secret": "BOUND", "prefix": "Bearer " },
                "TOKEN_LIMIT": "4096", "PUBLIC_COPY": "literal-token-canary", "COOKIE": "second-literal-canary",
                "MYAPI_KEY": "ordinary-key-label"
            }
        } },
        "mcp_servers": {
            "repo": { "transport": "stdio", "command": ["unused", "--mode", "local-only"],
                "env": { "AUTH": "stdio-canary", "SERVER_MODE": "local-only" } },
            "remote": { "transport": "http", "url": "https://example.com", "headers": { "X-Key": "http-canary" },
                "auth": { "kind": "basic", "user": "service", "password": "password-canary" }
            },
            "bearer": { "transport": "http", "url": "https://example.com",
                "auth": { "kind": "bearer", "token": "bearer-canary" }
            }
        }
    })
}

#[test]
fn legacy_plan_keeps_configuration_visible_and_masks_credentials() {
    let mut spec = legacy_credential_spec();
    spec["agents"]["worker"]["system"] =
        json!("keep ordinary text, mask stdio-canary and bearer-canary and provider-secret");
    let (_dir, path) = write_script(&["BOUND", "DECLARED"], &spec, "");
    let print = |provider_key: &str| {
        orno()
            .env_remove("DECLARED")
            .env("OPENAI_API_KEY", provider_key)
            .env("BOUND", "bound-secret-canary")
            .args(["plan", &path])
            .assert()
            .success()
            .stdout(contains("canary").not())
    };
    let output = print("provider-secret");
    let changed_provider = print("/tmp/declared-root");
    let changed_plan: Value =
        serde_json::from_slice(&changed_provider.get_output().stdout).unwrap();
    assert_eq!(
        changed_plan["agents"]["worker"]["policy"]["roots"],
        json!(["***"])
    );
    let plan: Value = serde_json::from_slice(&output.get_output().stdout).unwrap();
    assert!(plan.get("middleware").is_none());
    let worker = &plan["agents"]["worker"];
    assert!(worker.get("middleware").is_none());
    assert_eq!(worker["price"], spec["agents"]["worker"]["price"]);
    assert_eq!(worker["policy"]["max_parse_retries"], 0);
    assert_eq!(worker["headers"]["Authorization"], "***");
    assert_eq!(
        worker["system"],
        "keep ordinary text, mask *** and *** and ***"
    );
    assert_eq!(worker["model"], "model-***");
    assert_eq!(worker["output_schema"]["x-***"], "***");
    let tools = worker["allowed_tools"].as_array().unwrap();
    assert_ne!(tools[0], tools[1]);
    assert_eq!(worker["policy"]["roots"], json!(["/tmp/declared-root"]));
    assert_eq!(
        plan["commands"]["inspect"]["argv"],
        json!(["unused", "***", "***", "***", "***", "***", "***"])
    );
    assert_eq!(
        plan["commands"]["inspect"]["env"],
        json!({
            "MODE": "read-only", "API_TOKEN": "***", "DECLARED": "***", "VALUE": "***",
            "HANDLE": { "$secret": "BOUND", "prefix": "Bearer " },
            "TOKEN_LIMIT": "4096", "PUBLIC_COPY": "***", "COOKIE": "***",
            "MYAPI_KEY": "ordinary-key-label"
        })
    );
    assert_eq!(plan["mcp_servers"]["remote"]["auth"]["kind"], "basic");
    let repo = &plan["mcp_servers"]["repo"];
    assert_eq!(repo["command"], json!(["unused", "--mode", "local-only"]));
    assert_eq!(
        repo["env"],
        json!({ "AUTH": "***", "SERVER_MODE": "local-only" })
    );
}

fn literal_env_credential_spec() -> Value {
    json!({
        "budget": budget(),
        "agents": { "worker": agent("openai", &strict_policy()) },
        "mcp_servers": { "repo": { "transport": "stdio", "command": ["unused"],
            "env": {
                "GITHUB_TOKEN": "ghp-env-canary", "UPSTREAM_ID": "opaque9canary7value",
                "DEBUG": "1", "REGION": "eu-west-1"
            } } }
    })
}

#[test]
fn plan_masks_the_env_literals_a_run_redacts() {
    // `orno run` builds its redactor from the same `literal_credentials()`.
    let (_dir, path) = write_script(&[], &literal_env_credential_spec(), "");
    let output = orno()
        .args(["plan", &path])
        .assert()
        .success()
        .stdout(contains("canary").not());
    let plan: Value = serde_json::from_slice(&output.get_output().stdout).unwrap();
    assert_eq!(
        plan["mcp_servers"]["repo"]["env"],
        json!({ "GITHUB_TOKEN": "***", "UPSTREAM_ID": "***", "DEBUG": "1", "REGION": "eu-west-1" })
    );
}

#[test]
fn validate_warns_about_a_literal_credential_env_value() {
    let (_dir, path) = write_script(&[], &literal_env_credential_spec(), "");
    orno()
        .args(["validate", &path])
        .assert()
        .success()
        .stderr(contains(
            "warning: `mcp_servers.repo.env.GITHUB_TOKEN` holds a literal credential",
        ))
        .stderr(contains(r#"secret("GITHUB_TOKEN")"#))
        .stderr(contains("UPSTREAM_ID").not());
}
