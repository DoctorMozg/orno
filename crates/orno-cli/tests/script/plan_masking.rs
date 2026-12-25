//! Credentials masked in printed plans and setup errors.

use super::*;

const MCP_AUTH_SOURCE: &str = r#"
export function plan() {
    const url = "https://mcp.example.invalid/rpc";
    return {
        budget: { max_agent_calls: 1, timeout_secs: 30 },
        mcp_servers: {
            shared: { transport: "http", url, auth: {
                kind: "oauth_client_secret", client_id: "fixture-client-id",
                client_secret: "fixture-client-secret", scopes: ["fixture-oauth-scope"],
                resource: "https://example.invalid/fixture-oauth-resource",
            } },
            signed: { transport: "http", url, auth: {
                kind: "oauth_private_key_jwt", client_id: "fixture-signed-id",
                private_key: "fixture-private-key", algorithm: "RS256",
                audience: "https://example.invalid/fixture-oauth-audience",
            } },
            basic: { transport: "http", url, auth: {
                kind: "basic", user: "fixture-basic-user", password: "fixture-password",
            } },
            bearer: { transport: "http", url, auth: {
                kind: "bearer", token: "fixture-bearer-token",
            } },
        },
    };
}
export async function run() {}
"#;

const MCP_AUTH_MARKERS: [&str; 10] = [
    "fixture-client-id",
    "fixture-client-secret",
    "fixture-oauth-scope",
    "fixture-oauth-resource",
    "fixture-signed-id",
    "fixture-private-key",
    "fixture-oauth-audience",
    "fixture-basic-user",
    "fixture-password",
    "fixture-bearer-token",
];

#[cfg(feature = "test-transport")]
#[test]
fn plan_and_draft_mask_oauth_credentials_and_anchors() {
    let (dir, path) = write_script("oauth.js", MCP_AUTH_SOURCE);
    let plan = orno().arg("plan").arg(&path).assert().success();
    let tape = dir.path().join("draft-tape.json");
    std::fs::write(
        &tape,
        serde_json::json!([{ "content": MCP_AUTH_SOURCE }]).to_string(),
    )
    .expect("write scripted draft");
    let draft = orno()
        .current_dir(dir.path())
        .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", tape)
        .env_remove("ORNO_TEST_SCRIPTED_REQUESTS")
        .args([
            "draft",
            "Write a test workflow",
            "--provider",
            "openai",
            "--model",
            "fixture-model",
            "--output",
            "draft.js",
        ])
        .assert()
        .success();

    let mut exposed = Vec::new();
    for (command, result) in [("plan", plan.get_output()), ("draft", draft.get_output())] {
        let stdout = String::from_utf8_lossy(&result.stdout);
        let stderr = String::from_utf8_lossy(&result.stderr);
        if MCP_AUTH_MARKERS
            .into_iter()
            .any(|marker| stdout.contains(marker) || stderr.contains(marker))
        {
            exposed.push(command);
        }
        let displayed: Value = serde_json::from_str(&stdout).expect("display JSON");
        let spec = if command == "plan" {
            &displayed
        } else {
            &displayed["plan"]
        };
        let servers = &spec["mcp_servers"];
        assert_eq!(servers["shared"]["url"], "https://mcp.example.invalid/rpc");
        assert_eq!(servers["shared"]["auth"]["kind"], "oauth_client_secret");
        assert_eq!(servers["signed"]["auth"]["algorithm"], "RS256");
        assert_eq!(servers["basic"]["auth"]["kind"], "basic");
        assert_eq!(servers["bearer"]["auth"]["kind"], "bearer");
    }

    assert!(
        exposed.is_empty(),
        "{exposed:?} exposed a fixture credential or auth anchor"
    );
}

#[test]
fn plan_masks_auth_metadata_and_handle_prefixes_in_console_records() {
    let source = MCP_AUTH_SOURCE
        .replace("return {", "const config = {")
        .replace(
            "};",
            "};\n    console.log(\"planning fixture server\", JSON.stringify(config.mcp_servers));\n    return config;",
        )
        .replace(
            "\"fixture-client-secret\"",
            r#"secret("MCP_SHARED", { prefix: "fixture-shared-prefix" })"#,
        );
    let source = format!(
        "import {{ secret }} from \"orno\";\nexport const secrets = [\"MCP_SHARED\"];\n{source}"
    );
    let (_dir, path) = write_script("oauth-console.js", &source);
    let result = orno()
        .arg("plan")
        .arg(&path)
        .env("MCP_SHARED", "fixture-resolved-credential")
        .assert()
        .success();
    let stdout = String::from_utf8_lossy(&result.get_output().stdout);
    let stderr = String::from_utf8_lossy(&result.get_output().stderr);
    assert!(stderr.contains("planning fixture server"));
    for marker in MCP_AUTH_MARKERS
        .into_iter()
        .chain(["fixture-shared-prefix"])
    {
        assert!(
            !stdout.contains(marker) && !stderr.contains(marker),
            "plan emits {marker}"
        );
    }
}

#[test]
fn run_masks_auth_metadata_in_post_resolution_setup_errors() {
    let (dir, path) = write_script(
        "missing-repo.js",
        &MCP_AUTH_SOURCE.replace(
            "mcp_servers: {",
            r#"git: { repo: "missing-fixture-client-id", max_worktrees: 1, merge_into: [] },
        mcp_servers: {"#,
        ),
    );
    let result = orno()
        .current_dir(dir.path())
        .arg("run")
        .arg(path)
        .assert()
        .failure();
    let stderr = String::from_utf8_lossy(&result.get_output().stderr);
    assert!(
        stderr.contains("the run needs a git repository"),
        "{stderr}"
    );
    assert!(
        !stderr.contains("fixture-client-id"),
        "run setup exposes the OAuth client id"
    );
}

#[test]
fn plan_masks_mcp_auth_handle_prefixes_and_keeps_names() {
    let cases = [
        (
            "shared",
            "client_secret",
            "MCP_SHARED",
            "fixture-client-secret",
        ),
        ("signed", "private_key", "MCP_SIGNED", "fixture-private-key"),
        ("basic", "password", "MCP_PASSWORD", "fixture-password"),
        ("bearer", "token", "MCP_BEARER", "fixture-bearer-token"),
    ];
    let mut source = MCP_AUTH_SOURCE.to_owned();
    for (_, _, name, marker) in cases {
        source = source.replace(
            &format!("{marker:?}"),
            &format!(r#"secret("{name}", {{ prefix: "{marker}-prefix" }})"#),
        );
    }
    let source = format!(
        r#"import {{ secret }} from "orno";
export const secrets = ["MCP_SHARED", "MCP_SIGNED", "MCP_PASSWORD", "MCP_BEARER"];
{source}"#
    );
    let (_dir, path) = write_script("oauth-handles.js", &source);
    let plan = orno()
        .arg("plan")
        .arg(&path)
        .envs(cases.map(|(_, _, name, _)| (name, "fixture-resolved-credential")))
        .assert()
        .success();
    let stdout = String::from_utf8_lossy(&plan.get_output().stdout);
    let stderr = String::from_utf8_lossy(&plan.get_output().stderr);
    let displayed: Value = serde_json::from_str(&stdout).expect("display JSON");
    assert!(
        !stdout.contains("fixture-resolved-credential")
            && !stderr.contains("fixture-resolved-credential")
    );
    for (server, field, name, marker) in cases {
        assert_eq!(
            displayed["mcp_servers"][server]["auth"][field]["$secret"],
            name
        );
        let prefix = format!("{marker}-prefix");
        assert!(
            !stdout.contains(&prefix) && !stderr.contains(&prefix),
            "{server} exposes its credential handle prefix"
        );
    }
}

#[test]
fn plan_preserves_ordinary_bash_env_and_masks_credentials() {
    let (_dir, path) = write_script(
        "bash-env.js",
        r#"
export function plan() {
    return {
        budget: { max_agent_calls: 1, timeout_secs: 30 },
        agents: { shell: {
            provider: "openai", model: "fixture-model", allowed_tools: ["Bash"],
            policy: {
                max_iterations: 1, max_total_tokens: 100, max_tool_calls: 1,
                max_subagent_depth: 0,
                allow_mutations: true, allow_network: true,
                bash_env: { set: {
                    MODE: "plain",
                    API_TOKEN: "fixture-bash-token",
                    UPSTREAM: "k9Fq2LzP0wXa7RtY",
                } },
            },
        } },
    };
}
export async function run() {}
"#,
    );
    let plan = orno().arg("plan").arg(&path).assert().success();
    let stdout = String::from_utf8_lossy(&plan.get_output().stdout);
    let stderr = String::from_utf8_lossy(&plan.get_output().stderr);
    for marker in ["fixture-bash-token", "k9Fq2LzP0wXa7RtY"] {
        assert!(
            !stdout.contains(marker) && !stderr.contains(marker),
            "plan exposes Bash credentials"
        );
    }
    let displayed: Value = serde_json::from_str(&stdout).expect("display JSON");
    assert_eq!(
        displayed["agents"]["shell"]["policy"]["bash_env"]["set"],
        serde_json::json!({"MODE": "plain", "API_TOKEN": "***", "UPSTREAM": "***"})
    );
}
