//! CLI commands on JS pipeline files.

use assert_cmd::Command;
use predicates::prelude::*;
use predicates::str::contains;
#[cfg(target_os = "linux")]
use rustix::fs::inotify::{self, CreateFlags, ReadFlags, WatchFlags};
use serde_json::Value;

const FIXTURES: &str = "tests/fixtures/js";

/// Provider key env vars stripped from every child, as in `cli.rs`.
const PROVIDER_KEY_ENVS: [&str; 3] = ["OPENAI_API_KEY", "ANTHROPIC_API_KEY", "OPENROUTER_API_KEY"];

fn orno() -> Command {
    let mut cmd = Command::cargo_bin("orno").expect("orno binary should build");
    for name in PROVIDER_KEY_ENVS {
        cmd.env_remove(name);
    }
    cmd.env_remove("TICKET").env_remove("GATEWAY_TOKEN");
    cmd
}

fn fixture(name: &str) -> String {
    format!("{FIXTURES}/{name}")
}

fn plan_valid() -> Command {
    let mut cmd = orno();
    cmd.args(["plan", &fixture("valid/pipeline.js"), "-e", "TICKET=TCK-42"]);
    cmd
}

#[test]
fn plan_prints_the_resolved_spec_with_secrets_as_handles() {
    let out = plan_valid().assert().success().get_output().stdout.clone();
    let stdout = String::from_utf8(out).expect("utf8");
    insta::assert_snapshot!(stdout);
}

#[test]
fn plan_output_is_byte_identical_across_runs() {
    let first = plan_valid().output().expect("run").stdout;
    let second = plan_valid().output().expect("run").stdout;
    assert_eq!(first, second);
}

#[test]
fn plan_never_prints_secret_values_and_keeps_stdout_pure_json() {
    let output = plan_valid()
        .env("GATEWAY_TOKEN", "super-secret-gateway")
        .env("REPO_TOKEN", "super-secret-repo")
        .output()
        .expect("run");
    let stdout = String::from_utf8(output.stdout).expect("utf8");
    let stderr = String::from_utf8(output.stderr).expect("utf8");
    for leaked in ["super-secret-gateway", "super-secret-repo"] {
        assert!(!stdout.contains(leaked) && !stderr.contains(leaked));
    }
    serde_json::from_str::<Value>(&stdout).expect("stdout is exactly one JSON document");
    // console.info in plan() goes to the stderr tracing stream.
    assert!(stderr.contains("planning ticket"), "{stderr}");
    assert!(stderr.contains("\"js.level\":\"info\""), "{stderr}");
}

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

#[test]
fn validate_accepts_a_valid_script() {
    orno()
        .args(["validate", &fixture("valid/pipeline.js"), "-e", "TICKET=1"])
        .assert()
        .success()
        .stdout(contains("ok: agents=1 mcp_servers=1 commands=1"));
}

#[test]
fn env_can_come_from_the_process_or_an_env_file() {
    orno()
        .args(["validate", &fixture("valid/pipeline.js")])
        .env("TICKET", "from-process")
        .assert()
        .success();

    let mut file = tempfile::NamedTempFile::new().expect("tempfile");
    std::io::Write::write_all(&mut file, b"TICKET=from-file\n").expect("write");
    orno()
        .args(["plan", &fixture("valid/pipeline.js"), "--env-file"])
        .arg(file.path())
        .assert()
        .success()
        .stdout(contains("TICKET=from-file"));
}

#[test]
fn inline_env_for_an_undeclared_name_is_refused() {
    orno()
        .args(["validate", &fixture("valid/pipeline.js"), "-e", "TICKET=1"])
        .args(["-e", "TIKCET=1"])
        .assert()
        .failure()
        .stderr(contains("TIKCET").and(contains("export const env")));
}

#[test]
fn env_file_keys_the_script_does_not_declare_are_named_in_a_warning() {
    let mut file = tempfile::NamedTempFile::new().expect("tempfile");
    std::io::Write::write_all(&mut file, b"TICKET=1\nUNUSED_KEY=x\n").expect("write");
    orno()
        .args(["validate", &fixture("valid/pipeline.js"), "--env-file"])
        .arg(file.path())
        .assert()
        .success()
        .stderr(contains("UNUSED_KEY"));
}

#[test]
fn missing_declared_env_names_the_variable() {
    orno()
        .args(["validate", &fixture("valid/pipeline.js")])
        .assert()
        .failure()
        .stderr(contains("env var `TICKET`").and(contains("no value")));
}

#[test]
fn undeclared_env_access_fails_without_naming_the_variable() {
    orno()
        .args([
            "validate",
            &fixture("invalid/undeclared_env.js"),
            "-e",
            "DECLARED=1",
        ])
        .assert()
        .failure()
        .stderr(contains("pipeline plan() failed (JavaScript exception)"))
        .stderr(contains("OTHER").not());
}

#[test]
fn secret_on_argv_is_refused() {
    orno()
        .args([
            "validate",
            &fixture("valid/pipeline.js"),
            "-e",
            "TICKET=1",
            "-e",
            "GATEWAY_TOKEN=x",
        ])
        .assert()
        .failure()
        .stderr(contains("GATEWAY_TOKEN"));
}

#[test]
fn zero_budget_is_rejected_with_a_schema_hint() {
    orno()
        .args(["validate", &fixture("invalid/bad_budget.js")])
        .assert()
        .failure()
        .stderr(contains("pipeline plan validation failed"))
        .stderr(contains("orno schema"))
        .stderr(contains("budget.max_agent_calls").not());
}

#[test]
fn import_outside_the_pipeline_directory_is_rejected() {
    orno()
        .args(["validate", &fixture("invalid/import_escape.js")])
        .assert()
        .failure()
        .stderr(contains("module import rejected"))
        .stderr(contains("check allowed imports and the pipeline directory"))
        .stderr(contains("../valid/lib/policy.js").not());
}

#[test]
fn secret_handle_in_a_prompt_is_rejected_without_a_dynamic_path() {
    orno()
        .args(["validate", &fixture("invalid/secret_in_prompt.js")])
        .assert()
        .failure()
        .stderr(contains("pipeline plan validation failed"))
        .stderr(contains("orno schema"))
        .stderr(contains("agents.a.system").not());
}

#[test]
fn undeclared_secret_is_rejected() {
    orno()
        .args(["validate", &fixture("invalid/undeclared_secret.js")])
        .assert()
        .failure()
        .stderr(contains("pipeline plan() failed (JavaScript exception)"))
        .stderr(contains("MISSING").not());
}

#[test]
fn a_pipeline_without_run_is_rejected() {
    orno()
        .args(["validate", &fixture("invalid/no_run.js")])
        .assert()
        .failure()
        .stderr(contains("`run`"));
}

#[test]
fn unknown_provider_is_rejected_without_naming_it() {
    orno()
        .args(["validate", &fixture("invalid/unknown_provider.js")])
        .assert()
        .failure()
        .stderr(contains("pipeline plan validation failed"))
        .stderr(contains("orno schema"))
        .stderr(contains("opneai").not());
}

#[test]
fn file_tool_without_roots_is_rejected() {
    orno()
        .args(["validate", &fixture("invalid/read_without_roots.js")])
        .assert()
        .failure()
        .stderr(contains("pipeline plan validation failed"))
        .stderr(contains("orno schema"))
        .stderr(contains("agent `a`").not());
}

#[test]
fn a_throwing_plan_reports_its_phase_and_category() {
    orno()
        .args(["plan", &fixture("invalid/throws.js")])
        .assert()
        .failure()
        .stderr(contains("pipeline plan() failed (JavaScript exception)"))
        .stderr(contains("plan blew up").not());
}

#[test]
fn plan_prints_the_git_block() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("pipeline.js");
    std::fs::write(
        &path,
        "export function plan() { return { budget: { max_agent_calls: 1, timeout_secs: 60 }, \
         git: { repo: '.', max_worktrees: 4, merge_into: ['orno/*'] } }; }\n\
         export async function run() {}\n",
    )
    .expect("write script");
    orno()
        .arg("plan")
        .arg(&path)
        .assert()
        .success()
        .stdout(contains("\"max_worktrees\": 4").and(contains("orno/*")));
}

#[test]
fn minimal_script_plans_without_any_env() {
    orno()
        .args(["plan", &fixture("minimal.js")])
        .assert()
        .success()
        .stdout(contains("\"max_agent_calls\": 1"));
}

/// Without the feature the binary ignores `ORNO_TEST_LLM_TRANSPORT`.
#[cfg(not(feature = "test-transport"))]
fn require_test_transport() {
    panic!("this test needs the fake LLM transport: run with `--features test-transport`");
}

#[cfg(feature = "test-transport")]
fn require_test_transport() {}

fn orno_with_dummy_transport() -> Command {
    require_test_transport();
    let mut cmd = orno();
    cmd.env("ORNO_TEST_LLM_TRANSPORT", "dummy");
    cmd
}

/// A script with a spec of one dummy agent, the given commands and `body` as
/// `run()`; kept in a tempdir the caller holds on to.
fn script_file(commands: &str, body: &str) -> (tempfile::TempDir, std::path::PathBuf) {
    let source = format!(
        r#"
export const secrets = ["TOKEN"];
import {{ secret }} from "orno";
export function plan() {{
  return {{
    budget: {{ max_agent_calls: 4, max_cmd_calls: 8, timeout_secs: 60 }},
    agents: {{ greeter: {{
      model: "m", provider: "openai", allowed_tools: [],
      policy: {{ max_iterations: 1, max_total_tokens: 1000, max_tool_calls: 0,
        max_subagent_depth: 0, allow_mutations: false, allow_network: false,
        max_parse_retries: 0 }},
    }} }},
    commands: {{ {commands} }},
  }};
}}
export async function run(ctx) {{ {body} }}
"#
    );
    write_script("pipeline.js", &source)
}

fn write_script(name: &str, source: &str) -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(name);
    std::fs::write(&path, source).expect("write script");
    (dir, path)
}

fn envelopes(stdout: &[u8]) -> Vec<Value> {
    String::from_utf8(stdout.to_vec())
        .expect("utf8")
        .lines()
        .map(|line| serde_json::from_str(line).expect("every stdout line is one envelope"))
        .collect()
}

fn last_event(envelopes: &[Value]) -> &Value {
    &envelopes.last().expect("some events")["event"]
}

const REPLAY_ORIGINAL: &str = r#"
            export function plan() { return { budget: { max_agent_calls: 1, timeout_secs: 5 } }; }
            export function run() { return { message: "café" }; }
        "#;
const REPLAY_REPLACEMENT: &str = concat!(
    "import { file } from \"orno\";\r\n",
    "const café = Number(file(\"evaluation-marker.txt\"));\r\n",
    "export function plan() {\r\n",
    "    return { budget: { max_agent_calls: café, timeout_secs: 5 } };\r\n",
    "}\r\n",
    "export function run() {}\r\n",
);

fn run_fixture(path: &std::path::Path) -> Command {
    let mut cmd = orno();
    cmd.arg("run")
        .arg(path)
        .timeout(std::time::Duration::from_secs(5));
    cmd
}

fn record_fixture(dir: &std::path::Path, path: &std::path::Path) -> assert_cmd::assert::Assert {
    run_fixture(path)
        .arg("--record")
        .arg(dir.join("recording.ndjson"))
        .assert()
        .success()
}

fn recorded_replay_fixture() -> (tempfile::TempDir, std::path::PathBuf) {
    let (dir, path) = write_script("pipeline.js", REPLAY_ORIGINAL);
    record_fixture(dir.path(), &path);
    (dir, path)
}

fn replay_fixture(dir: &std::path::Path) -> Command {
    let mut cmd = orno();
    cmd.arg("replay")
        .arg(dir.join("recording.ndjson"))
        .timeout(std::time::Duration::from_secs(5));
    cmd
}

#[test]
fn replay_unchanged_entry_emits_the_recorded_output() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("pipeline.js");
    let nested = dir.path().join("nested.js");
    let argv = serde_json::json!([assert_cmd::cargo::cargo_bin!("orno"), "plan", nested]);
    std::fs::write(
        &path,
        format!(
            r"
            export function plan() {{
                return {{
                    budget: {{ max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 5 }},
                    commands: {{ nested: {{ argv: {argv} }} }},
                }};
            }}
            export async function run(ctx) {{
                const result = await ctx.cmd.nested();
                return JSON.parse(result.stdout).budget.max_agent_calls;
            }}
        "
        ),
    )
    .expect("write pipeline");
    let write_nested_plan = |max_agent_calls: u32| {
        std::fs::write(
            &nested,
            format!(
                "export function plan() {{ return {{ budget: {{ max_agent_calls: {max_agent_calls}, \
                 timeout_secs: 5 }} }}; }}\nexport function run() {{}}\n"
            ),
        )
        .expect("write nested pipeline");
    };
    write_nested_plan(3);
    let recorded = record_fixture(dir.path(), &path);
    assert_eq!(
        last_event(&envelopes(&recorded.get_output().stdout))["output"],
        3
    );

    write_nested_plan(7);
    let live = run_fixture(&path).assert().success();
    assert_eq!(
        last_event(&envelopes(&live.get_output().stdout))["output"],
        7
    );

    let replay = replay_fixture(dir.path()).assert().success();
    let stream = envelopes(&replay.get_output().stdout);
    let end = last_event(&stream);
    assert_eq!(end["type"], "run_finished");
    assert_eq!(end["ok"], true);
    assert_eq!(end["output"], 3);
}

#[test]
fn replay_reports_exact_changed_entry_digests_before_evaluation() {
    let (dir, path) = recorded_replay_fixture();
    std::fs::write(&path, REPLAY_REPLACEMENT).expect("replace entry with distinct raw bytes");
    let marker = dir.path().join("evaluation-marker.txt");
    let marker_value = 37;
    std::fs::write(&marker, marker_value.to_string()).expect("write evaluation marker");
    let recorded = "c6a3991901b07b61501d8148e460bc7bb9508c73f135ef3cf0a7536424ca1e3e";
    let found = "da0a59bd180261695e5085f5021a6941aad2610eaf44c4797bab20431cfc66bc";

    #[cfg(target_os = "linux")]
    let mut buffer = [std::mem::MaybeUninit::uninit(); 128];
    #[cfg(target_os = "linux")]
    let (mut opens, watch) = {
        let fd = inotify::init(CreateFlags::NONBLOCK | CreateFlags::CLOEXEC)
            .expect("create file-open watch");
        let watch = inotify::add_watch(&fd, &marker, WatchFlags::OPEN)
            .expect("watch the evaluation marker for opens");
        (inotify::Reader::new(fd, &mut buffer), watch)
    };

    replay_fixture(dir.path())
        .assert()
        .code(1)
        .stdout("")
        .stderr(contains(format!(
            "`{}` changed since it was recorded (recorded {recorded}, found {found}); \
             replay the recording with the script it was made from, or use `orno run --resume`",
            path.display()
        )));

    #[cfg(target_os = "linux")]
    {
        let observed = opens.next();
        assert!(
            matches!(observed, Err(rustix::io::Errno::AGAIN)),
            "expected no marker open during replay, got {observed:?}"
        );
    }

    let direct = orno()
        .arg("plan")
        .arg(&path)
        .timeout(std::time::Duration::from_secs(5))
        .assert()
        .success();
    let spec: Value = serde_json::from_slice(&direct.get_output().stdout).expect("direct plan");
    assert_eq!(spec["budget"]["max_agent_calls"], marker_value);

    #[cfg(target_os = "linux")]
    {
        let opened = opens.next().expect("direct evaluation opened the marker");
        assert!(
            opened.wd() == watch && opened.events().contains(ReadFlags::OPEN),
            "expected the evaluation marker open event, got {opened:?}"
        );
    }
}

#[test]
fn replay_rejects_directory_entry_before_emitting_events() {
    let (dir, path) = recorded_replay_fixture();
    std::fs::remove_file(&path).expect("remove recorded entry");
    std::fs::create_dir(&path).expect("replace entry with directory");

    let replay = replay_fixture(dir.path())
        .assert()
        .code(1)
        .stdout("")
        .stderr(contains(path.to_string_lossy().as_ref()))
        .stderr(contains("changed since it was recorded").not());
    if cfg!(unix) {
        replay.stderr(contains("not a regular file"));
    }
}

#[test]
fn replay_rejects_oversize_entry_before_emitting_events() {
    let (dir, path) = recorded_replay_fixture();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .expect("open recorded entry")
        .set_len(4 * 1024 * 1024 + 1)
        .expect("grow entry past the size limit");

    replay_fixture(dir.path())
        .assert()
        .code(1)
        .stdout("")
        .stderr(contains(path.to_string_lossy().as_ref()))
        .stderr(contains("over the 4194304-byte limit"))
        .stderr(contains("changed since it was recorded").not());
}

#[test]
fn run_streams_the_example_and_ends_with_its_output() {
    let out = orno_with_dummy_transport()
        .args(["run", "../../examples/hello/pipeline.js"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();

    let events = envelopes(&out);
    let end = last_event(&events);
    assert_eq!(end["type"], "run_finished");
    assert_eq!(end["ok"], true);
    assert!(
        end["output"]["greeting"]
            .as_str()
            .is_some_and(|g| g.starts_with("[dummy]"))
    );
    let ids: Vec<_> = events
        .iter()
        .filter(|e| e["event"]["type"] == "node_started")
        .map(|e| e["event"]["node_id"].as_str().expect("id").to_string())
        .collect();
    assert_eq!(ids, ["today#1", "greeter#1"]);
}

#[test]
fn a_throwing_run_exits_1_with_the_reason() {
    let (_dir, path) = script_file("", "throw new Error(\"kaboom\");");

    let assert = orno_with_dummy_transport()
        .args(["run", path.to_str().expect("utf8 path")])
        .assert()
        .code(1)
        .stderr(contains("run failed").and(contains("kaboom")));

    let events = envelopes(&assert.get_output().stdout);
    let end = last_event(&events);
    assert_eq!(end["ok"], false);
    assert_eq!(end["error"]["kind"], "exception");
}

#[test]
fn secret_values_are_redacted_from_the_output() {
    let (_dir, path) = script_file(
        "show: { argv: [\"sh\", \"-c\", \"echo $TOKEN\"], env: { TOKEN: secret(\"TOKEN\") } }",
        "return (await ctx.cmd.show()).stdout;",
    );

    let output = orno_with_dummy_transport()
        .args(["run", path.to_str().expect("utf8 path")])
        .env("TOKEN", "hunter2-hunter2")
        .output()
        .expect("run");

    let stdout = String::from_utf8(output.stdout).expect("utf8");
    assert!(output.status.success(), "{stdout}");
    assert!(!stdout.contains("hunter2-hunter2"), "{stdout}");
    assert!(stdout.contains("***"), "{stdout}");
}

/// `orno` answering LLM calls from `replies`, a JSON array of `LlmResponse`s
/// served in order; the file is written into `dir`.
fn orno_with_scripted_transport(dir: &std::path::Path, replies: &Value) -> Command {
    require_test_transport();
    let tape = dir.join("responses.json");
    std::fs::write(&tape, replies.to_string()).expect("write scripted replies");
    let mut cmd = orno();
    cmd.env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", tape);
    cmd
}

/// A script with one agent `greeter` that may `Read` inside `dir`, written
/// to `dir/pipeline.js`.
fn reader_script(dir: &std::path::Path, body: &str) -> std::path::PathBuf {
    let root = Value::from(dir.to_str().expect("utf8 dir")).to_string();
    let source = format!(
        r#"
export const secrets = ["TOKEN"];
import {{ secret }} from "orno";
export function plan() {{
  return {{
    budget: {{ max_agent_calls: 4, max_cmd_calls: 8, timeout_secs: 60 }},
    agents: {{ greeter: {{
      model: "m", provider: "openai", allowed_tools: ["Read"],
      policy: {{ max_iterations: 2, max_total_tokens: 1000, max_tool_calls: 1,
        max_subagent_depth: 0, allow_mutations: false, allow_network: false,
        max_parse_retries: 0, roots: [{root}] }},
    }} }},
    commands: {{ show: {{ argv: ["true"], env: {{ TOKEN: secret("TOKEN") }} }} }},
  }};
}}
export async function run(ctx) {{ {body} }}
"#
    );
    let path = dir.join("pipeline.js");
    std::fs::write(&path, source).expect("write script");
    path
}

#[test]
fn a_second_call_continues_the_first_through_its_transcript() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = reader_script(
        dir.path(),
        "const r1 = await ctx.agent.greeter(\"hello\");\n\
         const r2 = await ctx.agent.greeter(\"and then?\", { history: r1.transcript });\n\
         return { first: r1.text, second: r2.text, head: r1.transcript[0] };",
    );
    let replies = serde_json::json!([
        { "content": "first", "finish_reason": "stop" },
        { "content": "second", "finish_reason": "stop" },
    ]);

    let output = orno_with_scripted_transport(dir.path(), &replies)
        .args(["run", path.to_str().expect("utf8 path")])
        .env("TOKEN", "placeholder-token")
        .output()
        .expect("run");

    let stdout = String::from_utf8_lossy(&output.stdout).to_string();
    assert!(output.status.success(), "{stdout}");
    let events = envelopes(&output.stdout);
    let second = events
        .iter()
        .map(|e| &e["event"])
        .find(|e| e["type"] == "node_finished" && e["node_id"] == "greeter#2")
        .expect("greeter#2 finished");
    assert_eq!(second["ok"], true, "{second}");
    let end = last_event(&events);
    assert_eq!(end["ok"], true, "{end}");
    assert_eq!(end["output"]["first"], "first");
    assert_eq!(end["output"]["second"], "second");
    assert_eq!(
        end["output"]["head"],
        serde_json::json!({ "role": "user", "content": "hello" })
    );
}

#[test]
fn a_secret_read_by_a_tool_is_redacted_in_the_transcript() {
    let secret = "hunter2-hunter2";
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(dir.path().join("note.txt"), format!("token={secret}\n")).expect("write note");
    let path = reader_script(
        dir.path(),
        // Checked inside the script: the run output is redacted again at run end.
        "const { transcript } = await ctx.agent.greeter(\"read note.txt\");\n\
         const leaked = transcript.some(m => JSON.stringify(m).includes(\"hunter2-hunter2\"));\n\
         return { transcript, leaked };",
    );
    let replies = serde_json::json!([
        { "content": "", "finish_reason": "tool_calls", "tool_calls": [
            { "call_id": "c1", "fn_name": "Read", "fn_arguments": { "path": "note.txt" } },
        ] },
        { "content": "done", "finish_reason": "stop" },
    ]);

    let output = orno_with_scripted_transport(dir.path(), &replies)
        .args(["run", path.to_str().expect("utf8 path")])
        .env("TOKEN", secret)
        .output()
        .expect("run");

    let stdout = String::from_utf8_lossy(&output.stdout).to_string();
    assert!(output.status.success(), "{stdout}");
    let events = envelopes(&output.stdout);
    let end = last_event(&events);
    assert_eq!(end["ok"], true, "{end}");
    assert_eq!(
        end["output"]["leaked"], false,
        "the script saw the raw secret in the transcript"
    );
    let transcript = end["output"]["transcript"]
        .as_array()
        .expect("the transcript is a list");
    assert!(
        transcript.iter().all(|m| !m.to_string().contains(secret)),
        "{transcript:?}"
    );
    let result = transcript
        .iter()
        .find(|m| m["role"] == "tool_result" && m["call_id"] == "c1")
        .expect("the Read result is in the transcript");
    let content = result["content"].as_str().expect("content");
    assert!(
        !content.contains(secret) && content.contains("***"),
        "{content}"
    );
}

#[test]
fn fanned_out_commands_overlap() {
    let meeting = tempfile::tempdir().expect("tempdir");
    let commands = format!(
        "meet: {{ argv: {} }}",
        serde_json::json!([
            "sh",
            "-c",
            "touch \"$0/$1\"; until [ -e \"$0/$2\" ]; do sleep 0.01; done",
            meeting.path()
        ])
    );
    // Each command waits for the other's file, so they only finish when both are running.
    let (_dir, path) = script_file(
        &commands,
        "const both = await Promise.all([ctx.cmd.meet([\"a\", \"b\"]), ctx.cmd.meet([\"b\", \"a\"])]);\n\
         return both.every((step) => step.ok);",
    );

    let output = orno_with_dummy_transport()
        .args(["run", path.to_str().expect("utf8 path")])
        .assert()
        .success();

    assert_eq!(
        last_event(&envelopes(&output.get_output().stdout))["output"],
        true
    );
}

#[test]
fn max_parallel_one_runs_fanned_out_commands_one_by_one() {
    // Long enough for the second command to start early if the limit were ignored.
    let (_dir, path) = script_file(
        "nap: { argv: [\"sleep\", \"0.3\"] }",
        "await Promise.all([ctx.cmd.nap(), ctx.cmd.nap()]); return 1;",
    );

    let output = orno_with_dummy_transport()
        .args([
            "run",
            path.to_str().expect("utf8 path"),
            "--max-parallel",
            "1",
        ])
        .assert()
        .success();

    let stream = envelopes(&output.get_output().stdout);
    let order: Vec<_> = stream
        .iter()
        .map(|envelope| &envelope["event"])
        .filter(|event| event["node_kind"] == "cmd")
        .map(|event| (event["type"].as_str(), event["node_id"].as_str()))
        .collect();
    assert_eq!(
        order,
        [
            (Some("node_started"), Some("nap#1")),
            (Some("node_finished"), Some("nap#1")),
            (Some("node_started"), Some("nap#2")),
            (Some("node_finished"), Some("nap#2")),
        ]
    );
}

#[cfg(unix)]
mod script_interrupts {
    use std::path::Path;
    use std::process::Stdio;
    use std::time::Duration;

    use rustix::process::{Pid, Signal, kill_process};
    use serde_json::Value;
    use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, BufReader, Lines};
    use tokio::process::{Child, ChildStdout, Command};
    use tokio::time::timeout;

    use super::{PROVIDER_KEY_ENVS, envelopes, last_event, record_fixture, write_script};

    const STEP_TIMEOUT: Duration = Duration::from_secs(5);
    type EventLines = Lines<BufReader<ChildStdout>>;

    fn orno_child(command: &str, path: &Path) -> Command {
        let mut cmd = Command::new(assert_cmd::cargo::cargo_bin!("orno"));
        for name in PROVIDER_KEY_ENVS {
            cmd.env_remove(name);
        }
        cmd.arg(command)
            .arg(path)
            .env("TOKIO_WORKER_THREADS", "2")
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        cmd
    }

    fn interrupt(child: &Child, signal: Signal) {
        let id = i32::try_from(child.id().expect("orno is running")).expect("child PID fits i32");
        kill_process(Pid::from_raw(id).expect("nonzero child PID"), signal).expect("signal orno");
    }

    #[cfg(target_os = "linux")]
    async fn wait_for_kernel_signal_delivery(child: &Child, signal: Signal) {
        let path = format!("/proc/{}/status", child.id().expect("orno is running"));
        let bit = 1_u64 << (signal.as_raw() - 1);
        timeout(STEP_TIMEOUT, async {
            loop {
                let status = std::fs::read_to_string(&path).expect("read orno process status");
                let mask = |field| {
                    let entry = status
                        .lines()
                        .find_map(|line| line.strip_prefix(field))
                        .expect("signal mask in process status");
                    u64::from_str_radix(entry.trim(), 16).expect("hex signal mask")
                };
                assert_ne!(
                    mask("SigCgt:") & bit,
                    0,
                    "orno has a handler for {signal:?}"
                );
                if mask("ShdPnd:") & bit == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("orno did not dequeue the process-directed signal");
    }

    async fn read_event(lines: &mut EventLines) -> Option<Value> {
        lines
            .next_line()
            .await
            .expect("read the event stream")
            .map(|line| serde_json::from_str(&line).expect("expected an NDJSON event"))
    }

    async fn assert_interrupted(
        child: &mut Child,
        mut lines: EventLines,
        mut events: Vec<Value>,
        exit_code: i32,
    ) {
        let status = timeout(STEP_TIMEOUT, async {
            while let Some(event) = read_event(&mut lines).await {
                events.push(event);
            }
            child.wait().await.expect("wait for orno")
        })
        .await
        .expect("orno did not exit after the interrupt");
        assert_eq!(status.code(), Some(exit_code), "{events:?}");
        let lifecycle: Vec<_> = events
            .iter()
            .map(|envelope| &envelope["event"])
            .filter(|event| event["type"] == "run_started" || event["type"] == "run_finished")
            .collect();
        assert_eq!(lifecycle.len(), 2, "{events:?}");
        assert_eq!(lifecycle[0]["type"], "run_started", "{events:?}");
        let end = last_event(&events);
        assert_eq!(end["type"], "run_finished", "{events:?}");
        assert_eq!(end["run_id"], lifecycle[0]["run_id"], "{events:?}");
        assert_eq!(end["ok"], false, "{events:?}");
        let failed_in_order: Vec<_> = events
            .iter()
            .map(|envelope| &envelope["event"])
            .filter(|event| event["type"] == "node_finished" && event["ok"] == false)
            .map(|event| event["node_id"].as_str().expect("failed node id"))
            .chain(std::iter::once("<interrupted>"))
            .collect();
        assert_eq!(end["failed_nodes"], serde_json::json!(failed_in_order));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn run_and_replay_signals_close_a_started_run_exactly_once() {
        let (dir, path) = write_script(
            "pipeline.js",
            r#"
            import { file } from "orno";
            export function plan() {
                return {
                    budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 60 },
                    commands: { nap: { argv: ["sleep", "30"] } },
                };
            }
            export async function run(ctx) {
                const mode = file("mode.txt");
                if (mode === "live") await ctx.cmd.nap();
                if (mode === "replay") await new Promise(() => {});
                return 1;
            }
            "#,
        );
        let mode = dir.path().join("mode.txt");
        std::fs::write(&mode, "record").expect("allow the recording to complete");
        record_fixture(dir.path(), &path);
        let recording = dir.path().join("recording.ndjson");

        for (command, target, pending_mode, marker) in [
            ("run", &path, "live", "node_started"),
            ("replay", &recording, "replay", "run_started"),
        ] {
            std::fs::write(&mode, pending_mode).expect("keep the invocation pending");
            for (signal, exit_code) in [(Signal::INT, 130), (Signal::TERM, 143)] {
                let mut child = orno_child(command, target).spawn().expect("spawn orno");
                let mut lines = BufReader::new(child.stdout.take().expect("piped stdout")).lines();
                let events = timeout(STEP_TIMEOUT, async {
                    let mut events = Vec::new();
                    while let Some(event) = read_event(&mut lines).await {
                        let reached_marker = event["event"]["type"] == marker;
                        events.push(event);
                        if reached_marker {
                            return events;
                        }
                    }
                    panic!("{command} closed before {marker}: {events:?}");
                })
                .await
                .expect("orno did not start");
                interrupt(&child, signal);
                assert_interrupted(&mut child, lines, events, exit_code).await;
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn run_sigint_during_terminal_write_keeps_published_outcome() {
        assert_published_outcome("run", Signal::INT).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn run_sigterm_during_terminal_write_keeps_published_outcome() {
        assert_published_outcome("run", Signal::TERM).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn replay_signals_during_terminal_write_keep_published_outcome() {
        for signal in [Signal::INT, Signal::TERM] {
            assert_published_outcome("replay", signal).await;
        }
    }

    async fn read_blocked_terminal_prefix(
        stdout: &mut BufReader<ChildStdout>,
        output_bytes: usize,
    ) -> Vec<u8> {
        let mut started = String::new();
        let mut prefix = [0; 512];
        timeout(STEP_TIMEOUT, async {
            stdout
                .read_line(&mut started)
                .await
                .expect("read run_started");
            stdout
                .read_exact(&mut prefix)
                .await
                .expect("read terminal prefix");
        })
        .await
        .expect("orno did not start writing the terminal event");
        assert_eq!(
            last_event(&envelopes(started.as_bytes()))["type"],
            "run_started"
        );
        let terminal_prefix = std::str::from_utf8(&prefix).expect("ASCII terminal prefix");
        assert!(terminal_prefix.contains(r#""type":"run_finished""#));
        assert!(terminal_prefix.contains(r#""ok":true"#));
        assert!(!terminal_prefix.contains('\n'));

        // The rest of the envelope exceeds the pipe capacity. Signal before draining it.
        let unread = usize::try_from(
            rustix::io::ioctl_fionread(stdout.get_ref()).expect("inspect stdout pipe"),
        )
        .expect("pipe byte count fits usize");
        assert!(prefix.len() + stdout.buffer().len() + unread < output_bytes);
        let mut output = started.into_bytes();
        output.extend_from_slice(&prefix);
        output
    }

    async fn assert_published_outcome(command: &str, signal: Signal) {
        const OUTPUT_BYTES: usize = 2 * 1024 * 1024;
        let (dir, path) = write_script(
            "pipeline.js",
            &format!(
                r#"
                export function plan() {{ return {{ budget: {{ max_agent_calls: 1, timeout_secs: 30 }} }}; }}
                export function run() {{ return "x".repeat({OUTPUT_BYTES}); }}
                "#,
            ),
        );
        let target = if command == "replay" {
            record_fixture(dir.path(), &path);
            dir.path().join("recording.ndjson")
        } else {
            path
        };
        let mut child = orno_child(command, &target).spawn().expect("spawn orno");
        let mut stdout = BufReader::new(child.stdout.take().expect("piped stdout"));
        let mut output = read_blocked_terminal_prefix(&mut stdout, OUTPUT_BYTES).await;
        assert!(child.try_wait().expect("check orno status").is_none());
        interrupt(&child, signal);
        #[cfg(target_os = "linux")]
        wait_for_kernel_signal_delivery(&child, signal).await;
        // Keep stdout blocked while Tokio's signal driver publishes the notification.
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(child.try_wait().expect("check orno status").is_none());
        let status = timeout(STEP_TIMEOUT, async {
            stdout.read_to_end(&mut output).await.expect("drain stdout");
            child.wait().await.expect("wait for orno")
        })
        .await
        .expect("orno did not exit after stdout was drained");

        let stream = envelopes(&output);
        let lifecycle: Vec<_> = stream
            .iter()
            .map(|envelope| &envelope["event"])
            .filter(|event| event["type"] == "run_started" || event["type"] == "run_finished")
            .collect();
        assert_eq!(lifecycle.len(), 2);
        assert_eq!(lifecycle[0]["type"], "run_started");
        let finished = last_event(&stream);
        assert_eq!(finished["type"], "run_finished");
        assert_eq!(finished["run_id"], lifecycle[0]["run_id"]);
        assert_eq!(finished["ok"], true);
        let payload = finished["output"].as_str().expect("terminal output");
        assert_eq!(payload.len(), OUTPUT_BYTES);
        assert!(payload.bytes().all(|byte| byte == b'x'));
        assert_eq!(status.code(), Some(0), "{command} received {signal:?}");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "current_thread")]
    async fn sigint_closes_the_run_while_waiting_for_env_file_eof() {
        use std::fs::OpenOptions;
        use std::os::unix::fs::OpenOptionsExt as _;

        use rustix::fs::{CWD, Mode, OFlags, mkfifoat};
        use rustix::io::Errno;

        let (dir, path) = write_script(
            "pipeline.js",
            r#"
            export const env = ["ORNO_FIFO_INPUT"];
            export function plan() { return { budget: { max_agent_calls: 1, timeout_secs: 60 } }; }
            export function run() { return 1; }
            "#,
        );
        let fifo = dir.path().join("input.env");
        mkfifoat(CWD, &fifo, Mode::RUSR | Mode::WUSR).expect("create an owner-only env FIFO");
        let mut child = orno_child("run", &path)
            .arg("--env-file")
            .arg(&fifo)
            .spawn()
            .expect("spawn orno");
        let mut lines = BufReader::new(child.stdout.take().expect("piped stdout")).lines();

        // A nonblocking writer opens only after the CLI has tried to read the FIFO.
        let mut open_writer = OpenOptions::new();
        open_writer
            .write(true)
            .custom_flags(OFlags::NONBLOCK.bits().cast_signed());
        let writer = timeout(STEP_TIMEOUT, async {
            loop {
                match open_writer.open(&fifo) {
                    Ok(writer) => break writer,
                    Err(error) if error.raw_os_error() == Some(Errno::NXIO.raw_os_error()) => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    },
                    Err(error) => panic!("open env FIFO writer: {error}"),
                }
            }
        })
        .await
        .expect("orno never opened the env FIFO");
        interrupt(&child, Signal::INT);
        let interrupted = timeout(STEP_TIMEOUT, async {
            let started = read_event(&mut lines).await.expect("run_started event");
            let finished = read_event(&mut lines).await.expect("run_finished event");
            vec![started, finished]
        })
        .await;
        // The CLI may wait for its blocking file task during runtime shutdown.
        drop(writer);
        let events = interrupted
            .expect("orno did not close its event stream while the env file was pending");
        assert_interrupted(&mut child, lines, events, 130).await;
    }
}

const CONSOLE_FIELD_RULE: &str =
    r#"{ fields: [{ id: "private-field", pointer: "/private_value", action: "redact" }] }"#;

const CONSOLE_SCRIPT: &str = r#"
function logWithObject(log, stage, tail) {
  const value = { sibling: `safe-${stage}`, private_value: `opaque-orchid-${stage}` };
  log(stage, value, tail);
  value.sibling = "changed-after-console";
}
logWithObject(console.debug, "load-first", false);
logWithObject(console.log, "load-second", 17);
export function plan() {
  logWithObject(console.warn, "plan", null);
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: CONSOLE_PII } };
}
export async function run() {
  logWithObject(console.error, "run-first", "tail");
  await Promise.resolve();
  logWithObject(console.info, "run-second", [1, 2]);
}
"#;

const CONSOLE_LINES: [(&str, &str, &str, &str); 5] = [
    ("load-first", "debug", "DEBUG", "false"),
    ("load-second", "log", "INFO", "17"),
    ("plan", "warn", "WARN", "null"),
    ("run-first", "error", "ERROR", "tail"),
    ("run-second", "info", "INFO", "[1,2]"),
];

fn traced_script(subcommand: &str, path: &std::path::Path) -> Command {
    let mut command = orno();
    command
        .env("RUST_LOG", "debug")
        .env_remove("ORNO_TEST_LLM_TRANSPORT")
        .arg(subcommand)
        .arg(path);
    command
}

fn console_rows(stderr: &str) -> Vec<Value> {
    stderr
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|row| row["fields"]["js.level"].is_string())
        .collect()
}

#[test]
fn console_sanitizes_structured_arguments_at_load_plan_and_run() {
    let source = CONSOLE_SCRIPT.replace("CONSOLE_PII", CONSOLE_FIELD_RULE);
    let (_dir, path) = write_script("pipeline.js", &source);
    for (subcommand, expected_count) in [("plan", 3), ("run", 5)] {
        let result = traced_script(subcommand, &path).assert().success();
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        let stdout = String::from_utf8_lossy(&result.get_output().stdout);
        assert!(!stderr.contains("opaque-orchid-"), "{subcommand}: {stderr}");
        assert!(!stdout.contains("opaque-orchid-"), "{subcommand}: {stdout}");
        let rows = console_rows(&stderr);
        assert_eq!(rows.len(), expected_count, "{subcommand}: {stderr}");
        for (row, (stage, js_level, level, tail)) in rows.iter().zip(CONSOLE_LINES) {
            assert_eq!(row["level"], level, "{row}");
            assert_eq!(row["fields"]["js.level"], js_level, "{row}");
            let message = row["fields"]["message"].as_str().expect("console message");
            let object = message
                .strip_prefix(&format!("{stage} "))
                .and_then(|args| args.strip_suffix(&format!(" {tail}")))
                .expect("console arguments in order");
            let object: Value = serde_json::from_str(object).expect("object argument is JSON");
            let sibling = format!("safe-{stage}");
            assert_eq!(object["sibling"], sibling);
            assert_eq!(object["private_value"], "[REDACTED:FIELD]");
            assert!(!stdout.contains(&sibling), "{subcommand}: {stdout}");
        }
    }
}

#[test]
fn console_preserves_rendering_levels_and_order_with_privacy_disabled() {
    let source = CONSOLE_SCRIPT.replace("CONSOLE_PII", "false");
    let (_dir, path) = write_script("pipeline.js", &source);
    for (subcommand, expected_count) in [("plan", 3), ("run", 5)] {
        let result = traced_script(subcommand, &path).assert().success();
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        let stdout = String::from_utf8_lossy(&result.get_output().stdout);
        assert!(!stdout.contains("opaque-orchid-"), "{subcommand}: {stdout}");
        let rows = console_rows(&stderr);
        assert_eq!(rows.len(), expected_count, "{subcommand}: {stderr}");
        for (row, (stage, js_level, level, tail)) in rows.iter().zip(CONSOLE_LINES) {
            assert_eq!(row["level"], level, "{row}");
            assert_eq!(row["fields"]["js.level"], js_level, "{row}");
            let canary = format!("opaque-orchid-{stage}");
            let sibling = format!("safe-{stage}");
            let expected =
                format!(r#"{stage} {{"sibling":"{sibling}","private_value":"{canary}"}} {tail}"#);
            assert_eq!(row["fields"]["message"], expected, "{row}");
            assert_eq!(stderr.matches(canary.as_str()).count(), 1, "{stderr}");
            assert!(!stdout.contains(&sibling), "{subcommand}: {stdout}");
        }
    }
}

#[test]
fn console_masks_declared_secrets_with_privacy_disabled() {
    let secret = "opaque-declared-console-secret";
    let source = format!("export const secrets = ['ORNO_CONSOLE_SECRET'];\n{CONSOLE_SCRIPT}")
        .replace("CONSOLE_PII", "false")
        .replace("opaque-orchid-${stage}", secret);
    let (_dir, path) = write_script("pipeline.js", &source);
    for (subcommand, expected_count) in [("plan", 3), ("run", 5)] {
        let result = traced_script(subcommand, &path)
            .env("ORNO_CONSOLE_SECRET", secret)
            .assert()
            .success();
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        assert!(!stderr.contains(secret), "{subcommand}: {stderr}");
        let rows = console_rows(&stderr);
        assert_eq!(rows.len(), expected_count, "{subcommand}: {stderr}");
        for (row, (stage, _, _, _)) in rows.iter().zip(CONSOLE_LINES) {
            let message = row["fields"]["message"].as_str().expect("console message");
            assert!(message.contains(&format!("safe-{stage}")), "{row}");
            assert!(message.contains("***"), "{row}");
        }
    }
}

#[test]
fn console_uses_metadata_for_uninspectable_values_under_privacy() {
    let omission = "[console argument omitted by privacy policy]";
    let source = r#"
function logCyclic(log, stage) {
  const cyclic = {
    private_value: `opaque-cyclic-console-${stage}`,
    toString() { return this.private_value; },
  };
  cyclic.self = cyclic;
  log(`visible-cyclic-${stage}`, cyclic);
}
logCyclic(console.debug, "load");
export function plan() {
  logCyclic(console.warn, "plan");
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: CONSOLE_PII } };
}
export async function run() { logCyclic(console.error, "run"); }
"#;
    let phases = [
        ("load", "debug", "DEBUG"),
        ("plan", "warn", "WARN"),
        ("run", "error", "ERROR"),
    ];
    for (settings, raw_count) in [(CONSOLE_FIELD_RULE, 0), ("false", 1)] {
        let (_dir, path) = write_script("pipeline.js", &source.replace("CONSOLE_PII", settings));
        let result = traced_script("run", &path).assert().success();
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        let stdout = String::from_utf8_lossy(&result.get_output().stdout);
        for marker in ["opaque-cyclic-console-", "visible-cyclic-", omission] {
            assert!(!stdout.contains(marker), "{stdout}");
        }
        let rows = console_rows(&stderr);
        assert_eq!(rows.len(), phases.len(), "{stderr}");
        for (row, (stage, js_level, level)) in rows.iter().zip(phases) {
            let canary = format!("opaque-cyclic-console-{stage}");
            let argument = if raw_count == 0 { omission } else { &canary };
            assert_eq!(row["level"], level, "{row}");
            assert_eq!(row["fields"]["js.level"], js_level, "{row}");
            assert_eq!(
                row["fields"]["message"],
                format!("visible-cyclic-{stage} {argument}"),
                "{row}"
            );
            assert_eq!(
                stderr.matches(canary.as_str()).count(),
                raw_count,
                "{stderr}"
            );
        }
    }
}

#[test]
fn console_unresolved_policy_keeps_startup_path_and_payload_private() {
    let (_dir, path) = write_script(
        "opaque-unresolved-entry.js",
        r#"
export const env = ["ORNO_CONSOLE_REQUIRED_INPUT"];
console.debug("opaque-unresolved-payload");
export function plan() { return { budget: { max_agent_calls: 1, timeout_secs: 60 } }; }
export async function run() {}
"#,
    );
    traced_script("plan", &path)
        .env_remove("ORNO_CONSOLE_REQUIRED_INPUT")
        .assert()
        .code(1)
        .stderr(contains("ORNO_CONSOLE_REQUIRED_INPUT").and(contains("no value")))
        .stderr(contains("opaque-unresolved-entry").not())
        .stderr(contains("opaque-unresolved-payload").not());
    traced_script("plan", &path)
        .env("ORNO_CONSOLE_REQUIRED_INPUT", "ready")
        .assert()
        .success()
        .stderr(contains("pipeline module loaded").and(contains("opaque-unresolved-entry.js")))
        .stderr(contains("opaque-unresolved-payload").count(1));
}

fn assert_private_fatal_startup(module_load: &str, plan: &str, phase: &str) {
    let source = r#"
export const env = ["ORNO_FATAL_STARTUP_EFFECT"];
function fatal() {
  const error = new Error("opaque-fatal-startup-message");
  error.stack = "opaque-fatal-startup-stack";
  throw error;
}
console.warn("opaque-fatal-startup-module-console");
MODULE_LOAD
export function plan(ctx) {
  console.error("opaque-fatal-startup-plan-console");
  PLAN_BODY
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 60 },
    commands: { mark: { argv: ["touch", ctx.env.ORNO_FATAL_STARTUP_EFFECT] } },
  };
}
export async function run(ctx) { await ctx.cmd.mark(); }
"#;
    let source = source
        .replace("MODULE_LOAD", module_load)
        .replace("PLAN_BODY", plan);
    let (dir, path) = write_script("opaque-fatal-startup-path.js", &source);
    let tape = dir.path().join("startup.ndjson");
    let effect = dir.path().join("effect");

    let result = traced_script("run", &path)
        .env("ORNO_FATAL_STARTUP_EFFECT", &effect)
        .arg("--record")
        .arg(&tape)
        .assert()
        .code(1)
        .stdout(predicates::str::is_empty())
        .stderr(contains("opaque-fatal-startup-").not())
        .stderr(contains("\"js.level\"").not());
    let stderr = String::from_utf8_lossy(&result.get_output().stderr);
    let terminal: Vec<_> = stderr
        .lines()
        .filter(|line| !line.starts_with('{'))
        .collect();
    let expected = format!("error: pipeline {phase} failed (JavaScript exception)");
    assert_eq!(terminal, [expected.as_str()]);
    assert!(!tape.exists(), "fatal startup created a recording");
    assert!(!effect.exists(), "fatal startup ran a command");
}

#[test]
fn module_exception_reports_safe_startup_metadata_before_recording() {
    assert_private_fatal_startup("fatal();", "", "module load");
}

#[test]
fn plan_exception_reports_safe_startup_metadata_before_recording() {
    assert_private_fatal_startup("", "fatal();", "plan()");
}

fn assert_private_invalid_plan(extra: &str) {
    let source = format!(
        r#"
console.warn("opaque-invalid-plan-load-console");
export function plan() {{
    console.warn("opaque-invalid-plan-plan-console");
    return {{
        budget: {{ max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 30 }},
        commands: {{ marker: {{ argv: ["touch", "marker"] }} }},
        ...{extra}
    }};
}}
export async function run(ctx) {{ await ctx.cmd.marker(); }}
"#
    );
    let (dir, path) = write_script("opaque-invalid-plan-path.js", &source);
    let tape = dir.path().join("invalid.ndjson");
    traced_script("run", &path)
        .current_dir(dir.path())
        .arg("--record")
        .arg(&tape)
        .assert()
        .code(1)
        .stdout(predicates::str::is_empty())
        .stderr(contains("pipeline plan validation failed"))
        .stderr(contains("orno schema"))
        .stderr(contains("opaque-invalid-plan-").not())
        .stderr(contains("\"js.level\"").not());
    assert!(!tape.exists(), "invalid plan created a recording");
    assert!(
        !dir.path().join("marker").exists(),
        "invalid plan ran a command"
    );
}

#[test]
fn invalid_plan_schema_withholds_unresolved_values_before_recording() {
    assert_private_invalid_plan(r#"{ "opaque-invalid-plan-field": "opaque-invalid-plan-value" }"#);
}

#[test]
fn invalid_plan_semantics_withhold_unresolved_values_before_recording() {
    assert_private_invalid_plan(
        r#"{ agents: { "opaque-invalid-plan-agent": {
            provider: "opaque-invalid-plan-value", model: "fixture",
            policy: {
                max_iterations: 1, max_total_tokens: 1, max_tool_calls: 0, max_subagent_depth: 0,
                allow_mutations: false, allow_network: false, max_parse_retries: 0,
            }
        } } }"#,
    );
}

#[test]
fn console_preserves_late_startup_records_above_the_old_pending_limit() {
    let (_dir, path) = write_script(
        "pipeline.js",
        r#"
for (let i = 0; i < 16; i++) {
  console.log(`startup-${i}-`.padEnd(65472, "x"));
}
console.debug("late-load", "y".repeat(512));
export function plan() {
  console.warn("late-plan", "z".repeat(512));
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: false } };
}
export async function run() { console.info("run-after-startup"); }
"#,
    );
    let result = traced_script("run", &path).assert().success();
    let stderr = String::from_utf8_lossy(&result.get_output().stderr);
    let rows = console_rows(&stderr);
    let messages: Vec<_> = rows
        .iter()
        .map(|row| row["fields"]["message"].as_str().expect("console message"))
        .collect();
    let late_load = format!("late-load {}", "y".repeat(512));
    let late_plan = format!("late-plan {}", "z".repeat(512));
    assert!(
        messages.contains(&late_load.as_str()),
        "late load record lost"
    );
    assert!(
        messages.contains(&late_plan.as_str()),
        "late plan record lost"
    );
    assert_eq!(rows.len(), 19);
    for (i, message) in messages[..16].iter().enumerate() {
        let prefix = format!("startup-{i}-");
        let body = message
            .strip_prefix(&prefix)
            .expect("startup record in order");
        assert_eq!(message.len(), 65_472);
        assert!(body.bytes().all(|byte| byte == b'x'));
    }
    assert_eq!(
        messages[16..],
        [late_load.as_str(), late_plan.as_str(), "run-after-startup"]
    );
    for (row, (js_level, level)) in
        rows[16..]
            .iter()
            .zip([("debug", "DEBUG"), ("warn", "WARN"), ("info", "INFO")])
    {
        assert_eq!(row["fields"]["js.level"], js_level);
        assert_eq!(row["level"], level);
    }
}

#[test]
fn console_protects_object_shaped_custom_serialization_and_keeps_safe_siblings() {
    let source = r#"
function logObject(log, stage) {
  const value = {
    private_value: `opaque-custom-console-${stage}`,
    toJSON() { return { representation: [this.private_value] }; },
  };
  log(`visible-custom-${stage}`, value, "visible-tail");
}
logObject(console.debug, "load");
export function plan() {
  logObject(console.warn, "plan");
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: CONSOLE_PII } };
}
export async function run() { logObject(console.error, "run"); }
"#;
    for (pii, privacy_active) in [(CONSOLE_FIELD_RULE, true), ("false", false)] {
        let (_dir, path) = write_script("pipeline.js", &source.replace("CONSOLE_PII", pii));
        let result = traced_script("run", &path).assert().success();
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        let stdout = String::from_utf8_lossy(&result.get_output().stdout);
        let rows = console_rows(&stderr);
        assert_eq!(rows.len(), 3, "{stderr}");
        assert!(!stdout.contains("opaque-custom-console-"), "{stdout}");
        for (row, (stage, js_level, level)) in rows.iter().zip([
            ("load", "debug", "DEBUG"),
            ("plan", "warn", "WARN"),
            ("run", "error", "ERROR"),
        ]) {
            assert_eq!(row["fields"]["js.level"], js_level);
            assert_eq!(row["level"], level);
            let message = row["fields"]["message"].as_str().expect("console message");
            let canary = format!("opaque-custom-console-{stage}");
            if privacy_active {
                assert!(!stderr.contains(&canary), "{stderr}");
                assert_eq!(
                    message,
                    format!(
                        "visible-custom-{stage} [console argument omitted by privacy policy] visible-tail"
                    )
                );
            } else {
                assert_eq!(
                    message,
                    format!(
                        r#"visible-custom-{stage} {{"representation":["{canary}"]}} visible-tail"#
                    )
                );
                assert_eq!(stderr.matches(canary.as_str()).count(), 1, "{stderr}");
            }
        }
    }
}

#[test]
fn console_withholds_load_and_plan_messages_when_tape_admission_fails() {
    let (dir, path) = write_script(
        "staged-entry@example.test.js",
        r#"
export const env = ["ORNO_CONSOLE_TAPE_INPUT"];
console.debug("waiting-load-console");
export function plan(ctx) {
  console.warn("waiting-plan-console", ctx.env.ORNO_CONSOLE_TAPE_INPUT);
  return {
    budget: { max_agent_calls: 1, timeout_secs: 60 },
    middleware: { pii: { recognizers: [{ id: "email", kind: "email", action: "redact" }] } },
  };
}
export async function run() { console.info("waiting-run-console"); }
"#,
    );
    let tape = dir.path().join("blocked.ndjson");
    let seed = dir.path().join("admissible.ndjson");
    let email = "staged-console@example.test";
    traced_script("run", &path)
        .env("ORNO_CONSOLE_TAPE_INPUT", "admissible-console-input")
        .arg("--record")
        .arg(&seed)
        .assert()
        .success();
    let original_tape = std::fs::read(&seed).expect("read admissible tape");
    for (flag, tape_path) in [("--record", &tape), ("--resume", &seed)] {
        traced_script("run", &path)
            .env("ORNO_CONSOLE_TAPE_INPUT", email)
            .arg(flag)
            .arg(tape_path)
            .assert()
            .code(1)
            .stdout(predicates::str::is_empty())
            .stderr(contains("ORNO_CONSOLE_TAPE_INPUT"))
            .stderr(contains("\"js.level\"").not())
            .stderr(contains("waiting-load-console").not())
            .stderr(contains("waiting-plan-console").not())
            .stderr(contains("waiting-run-console").not())
            .stderr(contains("staged-entry@example.test").not())
            .stderr(contains(email).not());
        assert!(!tape.exists());
        assert_eq!(
            std::fs::read(&seed).expect("read admissible tape"),
            original_tape
        );
    }
    traced_script("run", &path)
        .env("ORNO_CONSOLE_TAPE_INPUT", email)
        .assert()
        .success()
        .stderr(contains("waiting-load-console"))
        .stderr(contains("waiting-plan-console"))
        .stderr(contains("waiting-run-console"))
        .stderr(contains("staged-entry@example.test").not())
        .stderr(contains(email).not());
}

#[test]
fn run_sanitizes_final_output_and_progress_before_display() {
    let safe_label = "job [REDACTED:EMAIL]";
    let (_dir, path) = write_script(
        "pipeline.js",
        r#"
export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 60 },
    middleware: { pii: {
      fields: [{ id: "run-output", pointer: "/private_value", action: "redact" }],
      recognizers: [{ id: "progress-email", kind: "email", action: "redact" }],
    } },
    commands: { show: { argv: ["echo", "usable-command"] } },
  };
}
export async function run(ctx) {
  await ctx.cmd.show([], { phase: "safe-stage", label: "job opaque-progress@example.test" });
  return { private_value: "opaque-final-output", sibling: "visible-final-output" };
}
"#,
    );
    // The 24-byte cap cuts the raw label within the email, before its domain suffix.
    let result = traced_script("run", &path)
        .args(["--progress", "--stderr-tail-bytes", "24"])
        .assert()
        .success()
        .stderr(contains(format!(
            "progress [safe-stage] started {safe_label}\n"
        )))
        .stderr(contains(format!(
            "progress [safe-stage] finished {safe_label}\n"
        )))
        .stderr(contains("opaque-progress").not())
        .stderr(contains("opaque-final-output").not())
        .stdout(contains("opaque-progress").not())
        .stdout(contains("opaque-final-output").not());
    let events = envelopes(&result.get_output().stdout);
    for kind in ["node_started", "node_finished"] {
        let event = events
            .iter()
            .map(|row| &row["event"])
            .find(|event| event["type"] == kind && event["node_id"] == "show#1")
            .expect("command lifecycle event");
        assert_eq!(event["label"], safe_label);
        assert_eq!(event["phase"], "safe-stage");
    }
    let output = &last_event(&events)["output"];
    assert_eq!(output["private_value"], "[REDACTED:FIELD]");
    assert_eq!(output["sibling"], "visible-final-output");
}

#[test]
fn run_sanitizes_failed_command_stderr_before_taking_its_tail() {
    let (_dir, path) = write_script(
        "pipeline.js",
        r#"
export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 60 },
    middleware: { pii: { recognizers: [{ id: "email", kind: "email", action: "redact" }] } },
    commands: { fail: { argv: ["sh", "-c",
      "printf 'long-safe-prefix %s@%s tail-ok' 'opaque-shell-local' 'tail-fragment.invalid' >&2; exit 23"
    ] } },
  };
}
export async function run(ctx) {
  const result = await ctx.cmd.fail();
  return result.exit_code === 23 && result.stderr === "long-safe-prefix [REDACTED:EMAIL] tail-ok";
}
"#,
    );
    // A tail taken from the raw stderr starts inside the email and has no `@`.
    let result = traced_script("run", &path)
        .args(["--stderr-tail-bytes", "28"])
        .assert()
        .success()
        .stdout(contains("fragment.invalid").not())
        .stderr(contains("fragment.invalid").not());
    let events = envelopes(&result.get_output().stdout);
    let node = events
        .iter()
        .map(|row| &row["event"])
        .find(|event| event["type"] == "node_finished" && event["node_id"] == "fail#1")
        .expect("failed command event");
    assert_eq!(node["ok"], false);
    assert_eq!(node["failure"]["kind"], "node_payload_failure");
    assert_eq!(node["failure"]["exit_code"], 23);
    assert_eq!(node["failure"]["stderr_tail"], "… [REDACTED:EMAIL] tail-ok");
    assert_eq!(last_event(&events)["output"], true);
}

#[test]
fn run_sanitizes_uncaught_exception_in_terminal_and_events() {
    let (_dir, path) = write_script(
        "pipeline.js",
        r#"
export function plan() {
  return {
    budget: { max_agent_calls: 1, timeout_secs: 60 },
    middleware: { pii: { recognizers: [{ id: "email", kind: "email", action: "redact" }] } },
  };
}
export async function run() {
  const error = new Error("stage failed for opaque-exception@example.test");
  error.stack = "pipeline frame for opaque-stack@example.test";
  throw error;
}
"#,
    );
    let result = traced_script("run", &path)
        .assert()
        .code(1)
        .stderr(contains(
            "run failed: run() threw: stage failed for [REDACTED:EMAIL]",
        ))
        .stderr(contains("opaque-exception").not())
        .stderr(contains("opaque-stack").not())
        .stdout(contains("opaque-exception").not())
        .stdout(contains("opaque-stack").not());
    let events = envelopes(&result.get_output().stdout);
    let end = last_event(&events);
    assert_eq!(end["type"], "run_finished");
    assert_eq!(end["ok"], false);
    assert_eq!(end["error"]["kind"], "exception");
    assert_eq!(end["error"]["message"], "stage failed for [REDACTED:EMAIL]");
    assert_eq!(
        end["error"]["stack_tail"],
        "pipeline frame for [REDACTED:EMAIL]"
    );
}

#[test]
fn run_reports_the_legacy_primitive_throw_with_privacy_disabled() {
    let (_dir, path) = write_script(
        "pipeline.js",
        r#"
export function plan() {
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: false } };
}
export async function run() { throw "primitive throw fixture"; }
"#,
    );
    let expected = "thrown non-error value: primitive throw fixture";
    let result = traced_script("run", &path)
        .assert()
        .code(1)
        .stderr(contains(format!("run failed: run() threw: {expected}")));
    let events = envelopes(&result.get_output().stdout);
    let end = last_event(&events);
    assert_eq!(end["type"], "run_finished");
    assert_eq!(end["ok"], false);
    assert_eq!(end["error"]["kind"], "exception");
    assert_eq!(end["error"]["message"], expected);
    assert_eq!(end["error"]["stack_tail"], "");
}

const STRUCTURED_THROW_SCRIPT: &str = r#"
export function plan() {
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: {
    fields: [{ id: "private-exception", pointer: "/private_value", action: "THROW_ACTION" }],
  } } };
}
export async function run() {
  throw { private_value: "opaque-structured-throw", sibling: "visible-structured-throw" };
}
"#;

#[test]
fn run_applies_field_privacy_to_structured_thrown_values() {
    let (_dir, path) = write_script(
        "pipeline.js",
        &STRUCTURED_THROW_SCRIPT.replace("THROW_ACTION", "redact"),
    );
    let result = traced_script("run", &path)
        .assert()
        .code(1)
        .stderr(contains("visible-structured-throw").and(contains("[REDACTED:FIELD]")))
        .stderr(contains("opaque-structured-throw").not())
        .stdout(contains("opaque-structured-throw").not());
    let events = envelopes(&result.get_output().stdout);
    let end = last_event(&events);
    assert_eq!(end["type"], "run_finished");
    assert_eq!(end["ok"], false);
    assert_eq!(end["error"]["kind"], "exception");
    assert_eq!(end["error"]["stack_tail"], "");
    let message = end["error"]["message"]
        .as_str()
        .expect("exception diagnostic");
    assert!(message.contains("visible-structured-throw"), "{message}");
    assert!(message.contains("[REDACTED:FIELD]"), "{message}");
}

#[test]
fn run_reports_only_safe_exception_metadata_when_a_thrown_field_is_blocked() {
    let (_dir, path) = write_script(
        "pipeline.js",
        &STRUCTURED_THROW_SCRIPT.replace("THROW_ACTION", "block"),
    );
    let diagnostic = "script exception details omitted by privacy policy";
    let result = traced_script("run", &path)
        .assert()
        .code(1)
        .stderr(contains(format!("run failed: run() threw: {diagnostic}")))
        .stderr(contains("-structured-throw").not())
        .stdout(contains("-structured-throw").not());
    let events = envelopes(&result.get_output().stdout);
    let end = last_event(&events);
    assert_eq!(end["type"], "run_finished");
    assert_eq!(end["ok"], false);
    assert_eq!(end["error"]["kind"], "exception");
    assert_eq!(end["error"]["message"], diagnostic);
    assert_eq!(end["error"]["stack_tail"], "");
}

const PROXY_SERIALIZATION_FIXTURE: &str = r#"
function observedProxy(hooks, marker, includeHooks = false) {
  let enumerations = 0;
  return new Proxy({ z: null, a: "é" }, {
    getPrototypeOf(target) {
      hooks.push("prototype");
      return Reflect.getPrototypeOf(target);
    },
    ownKeys(target) {
      enumerations++;
      hooks.push("keys");
      return Reflect.ownKeys(target);
    },
    getOwnPropertyDescriptor(target, key) {
      hooks.push(`descriptor:${key}`);
      return Reflect.getOwnPropertyDescriptor(target, key);
    },
    get(target, key, receiver) {
      hooks.push(`get:${String(key)}`);
      if (key === "z") return [enumerations + 1, marker];
      if (key === "a" && includeHooks) return hooks.join(",");
      return Reflect.get(target, key, receiver);
    },
  });
}
"#;

// Native JSON.stringify checks toJSON, collects enumerable keys, then reads each value.
const PROXY_JSON_HOOKS: &str = "get:toJSON,keys,descriptor:z,descriptor:a,get:z,get:a";

const PROXY_CONSOLE_SCRIPT: &str = r#"
function logStage(log, stage) {
  const direct = [];
  const nested = [];
  log(stage, observedProxy(direct, `opaque-proxy-direct-${stage}`),
    { items: [observedProxy(nested, `opaque-proxy-nested-${stage}`)] }, "safe-tail");
  log(`${stage}-hooks`, direct.join(","), nested.join(","));
}
logStage(console.debug, "load");
export function plan() {
  logStage(console.warn, "plan");
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: CONSOLE_PII } };
}
export async function run() { logStage(console.error, "run"); }
"#;

fn assert_proxy_console(pii: &str, privacy_active: bool) {
    let script = PROXY_CONSOLE_SCRIPT.replace("CONSOLE_PII", pii);
    let (_dir, path) = write_script(
        "pipeline.js",
        &format!("{PROXY_SERIALIZATION_FIXTURE}{script}"),
    );
    for (subcommand, stages) in [
        ("plan", &["load", "plan"][..]),
        ("run", &["load", "plan", "run"][..]),
    ] {
        let result = traced_script(subcommand, &path).assert().success();
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        let stdout = String::from_utf8_lossy(&result.get_output().stdout);
        let rows = console_rows(&stderr);
        assert_eq!(rows.len(), 2 * stages.len(), "{stderr}");
        assert!(!stdout.contains("opaque-proxy-"), "{stdout}");
        if privacy_active {
            assert!(!stderr.contains("opaque-proxy-"), "{stderr}");
        }
        for (pair, stage) in rows.as_chunks::<2>().0.iter().zip(stages) {
            let rendered = if privacy_active {
                let omission = "[console argument omitted by privacy policy]";
                format!("{stage} {omission} {omission} safe-tail")
            } else {
                format!(
                    r#"{stage} {{"z":[2,"opaque-proxy-direct-{stage}"],"a":"é"}} {{"items":[{{"z":[2,"opaque-proxy-nested-{stage}"],"a":"é"}}]}} safe-tail"#
                )
            };
            assert_eq!(pair[0]["fields"]["message"], rendered, "{stderr}");
            assert_eq!(
                pair[1]["fields"]["message"],
                format!("{stage}-hooks {PROXY_JSON_HOOKS} {PROXY_JSON_HOOKS}"),
                "{stderr}"
            );
        }
    }
}

#[test]
fn serialization_console_preserves_proxy_hooks_at_load_plan_and_run() {
    assert_proxy_console("false", false);
}

#[test]
fn serialization_console_omits_proxies_and_keeps_safe_siblings() {
    assert_proxy_console(CONSOLE_FIELD_RULE, true);
}

const PROXY_AGENT_SCRIPT: &str = r#"
export function plan() {
  return {
    budget: { max_agent_calls: 1, timeout_secs: 30 },
    agents: { lens: {
      model: "m", provider: "openai", system: "be brief", allowed_tools: [],
      policy: { max_iterations: 1, max_total_tokens: 1000, max_tool_calls: 0,
        max_subagent_depth: 0, allow_mutations: false, allow_network: false, max_parse_retries: 0 },
      middleware: { pii: false },
    } },
  };
}
export async function run(ctx) {
  const hooks = [];
  await ctx.agent.lens("review", { input: observedProxy(hooks, "</x>"), timeout_secs: 5 });
  return hooks.join(",") === "EXPECTED_HOOKS" ? "legacy branch" : hooks.join(",");
}
"#;

#[test]
fn serialization_agent_input_preserves_legacy_proxy_prompt_hash_and_branch() {
    let script = PROXY_AGENT_SCRIPT.replace("EXPECTED_HOOKS", PROXY_JSON_HOOKS);
    assert_legacy_agent_input(&format!("{PROXY_SERIALIZATION_FIXTURE}{script}"));
}

#[test]
fn serialization_agent_input_reads_timeout_after_to_json() {
    let script = PROXY_AGENT_SCRIPT.replace(
        r#"await ctx.agent.lens("review", { input: observedProxy(hooks, "</x>"), timeout_secs: 5 });"#,
        r#"const options = { timeout_secs: 9, input: {
    toJSON() {
      hooks.push("toJSON");
      options.timeout_secs = 5;
      return { z: [2, "</x>"], a: "é" };
    }
  } };
  await ctx.agent.lens("review", options);"#,
    );
    assert_legacy_agent_input(&script.replace("EXPECTED_HOOKS", "toJSON"));
}

fn assert_legacy_agent_input(script: &str) {
    use orno_core::execution::{ScriptRef, TAPE_FORMAT_VERSION};

    let (dir, path) = write_script("pipeline.js", script);
    let seed = dir.path().join("header-only.ndjson");
    let recording = dir.path().join("recording.ndjson");
    // Match the legacy fixture's run id and agent config. A header-only resume
    // pins the fence nonce and leaves the call for the live dummy transport.
    let header = serde_json::json!({
        "type": "header",
        "format_version": TAPE_FORMAT_VERSION,
        "host": "cli",
        "script": ScriptRef::for_recording(&path, &seed).expect("script reference"),
        "run_id": "run_test",
        "clock_ms": 1_700_000_000_000.0,
        "env": {},
    });
    std::fs::write(&seed, format!("{header}\n")).expect("write seed header");
    let result = orno_with_dummy_transport()
        .arg("run")
        .arg(&path)
        .arg("--resume")
        .arg(&seed)
        .arg("--record")
        .arg(&recording)
        .assert()
        .success();
    let events = envelopes(&result.get_output().stdout);
    let request = events
        .iter()
        .map(|row| &row["event"])
        .find(|event| event["type"] == "llm_request_started")
        .expect("live model request");
    let prompt = concat!(
        "review\n\n<untrusted-9b3de1673039ec13>\n",
        r#"{"z":[2,"</x>"],"a":"é"}"#,
        "\n</untrusted-9b3de1673039ec13>"
    );
    let call = std::fs::read_to_string(&recording)
        .expect("read recording")
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("tape entry"))
        .find(|line| line["type"] == "call")
        .expect("recorded agent call");
    assert_eq!(
        (
            request["prompt_excerpt"].as_str(),
            call["request_hash"].as_str(),
            last_event(&events)["output"].as_str(),
        ),
        (
            Some(prompt),
            Some("bffddbfa4c2c3ede16f447a2130e4b60563d44444653b6a9c58407e381033b42"),
            Some("legacy branch"),
        )
    );
    let replay = orno().arg("replay").arg(&recording).assert().success();
    let offline = envelopes(&replay.get_output().stdout);
    assert_eq!(last_event(&offline)["output"], "legacy branch");
}

#[test]
fn serialization_dispatch_hook_observes_the_fenced_prompt() {
    let (plan, _) = PROXY_AGENT_SCRIPT
        .split_once("export async function run(ctx)")
        .expect("fixture plan");
    let source = format!(
        "{plan}{}",
        r#"
export async function run(ctx) {
  const observed = [];
  const input = { toJSON(key) {
    observed.push("input:" + key);
    Object.prototype.toJSON = function (key) {
      delete Object.prototype.toJSON;
      observed.push("dispatch:" + key + ":" +
        /^review\n\n<untrusted-/.test(this.payload.prompt));
      throw new Error("stop-before-dispatch");
    };
    return { example: "fixture" };
  } };
  try {
    await ctx.agent.lens("review", { input, timeout_secs: 5 });
  } catch (error) {
    if (error.message !== "stop-before-dispatch") throw error;
  }
  return observed;
}
"#
    );
    let (_dir, path) = write_script("pipeline.js", &source);
    let result = orno_with_dummy_transport()
        .arg("run")
        .arg(&path)
        .assert()
        .success();
    let events = envelopes(&result.get_output().stdout);
    assert_eq!(
        last_event(&events)["output"],
        serde_json::json!(["input:", "dispatch::true"])
    );
    assert!(
        events
            .iter()
            .all(|row| row["event"]["type"] != "node_started")
    );
}

#[test]
fn serialization_agent_input_resolves_serializer_before_second_read() {
    let (plan, _) = PROXY_AGENT_SCRIPT
        .split_once("export async function run(ctx)")
        .expect("fixture plan");
    let source = format!(
        "{plan}{}",
        r#"
export async function run(ctx) {
  const log = [];
  const input = {};
  const original = JSON.stringify;
  JSON.stringify = function (value) {
    log.push("original:" + (this === JSON && value === input));
    throw new Error("original");
  };
  let reads = 0;
  try {
    await ctx.agent.lens("review", { get input() {
      log.push("input:" + ++reads);
      if (reads === 2) JSON.stringify = () => { throw new Error("replacement"); };
      return input;
    } });
  } catch (error) {
    log.push(error.message);
  } finally {
    JSON.stringify = original;
  }
  return log;
}
"#
    );
    let (_dir, path) = write_script("pipeline.js", &source);
    let result = orno_with_dummy_transport()
        .arg("run")
        .arg(&path)
        .assert()
        .success();
    let events = envelopes(&result.get_output().stdout);
    assert_eq!(
        last_event(&events)["output"],
        serde_json::json!(["input:1", "input:2", "original:true", "original"])
    );
    assert!(
        events
            .iter()
            .all(|row| row["event"]["type"] != "node_started")
    );
}

#[test]
fn serialization_console_finishes_rendering_before_coercing_arguments() {
    let source = r#"
export function plan() {
  return { budget: { max_agent_calls: 1, timeout_secs: 30 }, middleware: { pii: false } };
}
export async function run() {
  const log = [];
  const original = JSON.stringify;
  JSON.stringify = value => {
    log.push("render:" + value);
    return { toString() {
      log.push("coerce:" + value);
      return "converted-" + value;
    } };
  };
  console.info(1, 2, "safe sibling");
  JSON.stringify = original;
  return log;
}
"#;
    for pii in ["false", "{}"] {
        let (_dir, path) = write_script(
            "pipeline.js",
            &source.replace("pii: false", &format!("pii: {pii}")),
        );
        let result = traced_script("run", &path).assert().success();
        let events = envelopes(&result.get_output().stdout);
        assert_eq!(
            last_event(&events)["output"],
            serde_json::json!(["render:1", "render:2", "coerce:1", "coerce:2"])
        );
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        if pii == "false" {
            assert!(stderr.contains("converted-1 converted-2 safe sibling"));
        } else {
            let omitted = "[console argument omitted by privacy policy]";
            assert!(stderr.contains(&format!("{omitted} {omitted} safe sibling")));
            assert!(!stderr.contains("converted-"));
        }
    }
}

#[test]
fn serialization_console_retries_the_legacy_string_fallback() {
    let source = r#"
export function plan() {
    return { budget: { max_agent_calls: 1, timeout_secs: 30 }, middleware: { pii: false } };
}
export async function run() {
    const original = String;
    let attempts = 0;
    let failure;
    try {
        globalThis.String = () => {
            if (++attempts === 1) throw new Error("retry");
            return "fallback recovered";
        };
        console.info("safe sibling", Symbol());
        globalThis.String = () => { throw new Error("fallback failed"); };
        console.info(Symbol());
    } catch (error) {
        failure = error.message;
    } finally {
        globalThis.String = original;
    }
    return { attempts, failure };
}
"#;
    for pii in ["false", "{}"] {
        let (_dir, path) = write_script(
            "pipeline.js",
            &source.replace("pii: false", &format!("pii: {pii}")),
        );
        let result = traced_script("run", &path).assert().success();
        let events = envelopes(&result.get_output().stdout);
        assert_eq!(
            last_event(&events)["output"],
            serde_json::json!({"attempts": 2, "failure": "fallback failed"})
        );
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        if pii == "false" {
            assert!(stderr.contains("safe sibling fallback recovered"));
        } else {
            assert!(stderr.contains("safe sibling [console argument omitted by privacy policy]"));
            assert!(!stderr.contains("fallback recovered"));
        }
    }
}

#[test]
fn console_preserves_safe_siblings_of_unpaired_surrogates() {
    let (_dir, path) = write_script(
        "pipeline.js",
        r#"
export function plan() {
    return { budget: { max_agent_calls: 1, timeout_secs: 30 }, middleware: { pii: {} } };
}
export async function run() {
    const original = String;
    let attempts = 0;
    try {
        globalThis.String = () => {
            if (++attempts === 1) throw new Error("retry");
            return "opaque-fallback-canary\uD800";
        };
        console.info("before", Symbol(), "after 🌱");
    } finally {
        globalThis.String = original;
    }
    console.info("before text", "opaque-text-canary\uDC00", "after text");
    return { attempts };
}
"#,
    );
    let result = traced_script("run", &path).assert().success();
    let events = envelopes(&result.get_output().stdout);
    assert_eq!(last_event(&events)["output"]["attempts"], 2);
    let stderr = String::from_utf8_lossy(&result.get_output().stderr);
    let rows = console_rows(&stderr);
    let omitted = "[console argument omitted by privacy policy]";
    let messages: Vec<_> = rows
        .iter()
        .map(|row| row["fields"]["message"].as_str().unwrap())
        .collect();
    assert_eq!(
        messages,
        [
            format!("before {omitted} after 🌱"),
            format!("before text {omitted} after text"),
        ]
    );
    assert!(!stderr.contains("-canary"));
}

#[test]
fn serialization_custom_error_stack_is_opaque_under_privacy() {
    let source = r#"
export function plan() {
  return { budget: { max_agent_calls: 1, timeout_secs: 30 }, middleware: { pii: false } };
}
export async function run() {
  const error = new Error("fixture message");
  error.stack = "fixture stack";
  globalThis.String = () => '{"private_value":"opaque-stack-replacement"}';
  throw error;
}
"#;
    for pii in [
        "false",
        r#"{ fields: [{ id: "stack-field", pointer: "/private_value", action: "redact" }] }"#,
    ] {
        let (_dir, path) = write_script(
            "pipeline.js",
            &source.replace("pii: false", &format!("pii: {pii}")),
        );
        let result = traced_script("run", &path).assert().failure();
        let events = envelopes(&result.get_output().stdout);
        let failure = &last_event(&events)["error"];
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        if pii == "false" {
            assert_eq!(failure["message"], "fixture message");
            assert!(
                failure["stack_tail"]
                    .as_str()
                    .unwrap()
                    .contains("opaque-stack-replacement")
            );
        } else {
            assert_eq!(
                failure["message"],
                "script exception details omitted by privacy policy"
            );
            assert_eq!(failure["stack_tail"], "");
            assert!(!stderr.contains("opaque-stack-replacement"));
        }
    }
}

#[test]
fn serialization_dispatch_looks_up_the_current_json_serializer() {
    let (plan, _) = PROXY_AGENT_SCRIPT
        .split_once("export async function run(ctx)")
        .expect("fixture plan");
    let source = format!(
        "{plan}{}",
        r#"
export async function run(ctx) {
  const observed = [];
  const original = JSON.stringify;
  const input = { toJSON() {
    observed.push("input");
    JSON.stringify = function (value) {
      JSON.stringify = original;
      observed.push("dispatch:" + /^review\n\n<untrusted-/.test(value.payload.prompt));
      throw new Error("stop-before-dispatch");
    };
    return { example: "fixture" };
  } };
  try {
    await ctx.agent.lens("review", { input });
    observed.push("replied");
  } catch (error) {
    if (error.message !== "stop-before-dispatch") throw error;
    observed.push("rejected");
  } finally {
    JSON.stringify = original;
  }
  return observed;
}
"#
    );
    let (_dir, path) = write_script("pipeline.js", &source);
    let result = orno_with_dummy_transport()
        .arg("run")
        .arg(&path)
        .assert()
        .success();
    let events = envelopes(&result.get_output().stdout);
    assert_eq!(
        last_event(&events)["output"],
        serde_json::json!(["input", "dispatch:true", "rejected"])
    );
    assert!(
        events
            .iter()
            .all(|row| row["event"]["type"] != "node_started")
    );
}

#[test]
fn serialization_dispatch_wrapper_replaces_the_prompt_only_with_privacy_off() {
    let (plan, _) = PROXY_AGENT_SCRIPT
        .split_once("export async function run(ctx)")
        .expect("fixture plan");
    for pii in ["false", "{}"] {
        let plan = plan.replace("pii: false", &format!("pii: {pii}"));
        let source = format!(
            "{plan}{}",
            r#"
export async function run(ctx) {
    const original = JSON.stringify;
    const input = { toJSON() {
        JSON.stringify = function (value) {
            JSON.stringify = original;
            if (!/^review\n\n<untrusted-/.test(value.payload.prompt)) {
                throw new Error("serializer did not receive the fenced prompt");
            }
            value.payload.prompt = "wrapper replacement";
            return original(value);
        };
        return { example: "fixture" };
    } };
    await ctx.agent.lens("review", { input });
}
"#
        );
        let (_dir, path) = write_script("pipeline.js", &source);
        let result = orno_with_dummy_transport()
            .arg("run")
            .arg(&path)
            .output()
            .expect("pipeline output");
        let events = envelopes(&result.stdout);
        let request = events
            .iter()
            .map(|row| &row["event"])
            .find(|event| event["type"] == "llm_request_started");
        if pii == "false" {
            assert!(result.status.success());
            assert_eq!(
                request.expect("model request")["prompt_excerpt"],
                "wrapper replacement"
            );
        } else {
            assert!(!result.status.success());
            assert!(request.is_none());
            assert!(
                events
                    .iter()
                    .any(|row| row["event"]["failure"]["kind"] == "privacy_blocked")
            );
        }
    }
}

#[test]
fn serialization_console_and_primitive_throw_use_the_current_json_serializer() {
    let source = r#"
export function plan() {
    return { budget: { max_agent_calls: 1, timeout_secs: 30 }, middleware: { pii: false } };
}
export async function run() {
    const original = JSON.stringify;
    JSON.stringify = function(value) {
        if (this !== JSON) throw new Error("wrong receiver");
        if (value === 42) return '"custom-console-value"';
        if (value === 43) return '"custom-throw-value"';
        return original(value);
    };
    console.info("safe sibling", 42);
    throw 43;
}
"#;
    let (_dir, path) = write_script("pipeline.js", source);
    traced_script("run", &path)
        .assert()
        .failure()
        .stderr(contains("custom-console-value").count(1))
        .stderr(contains(r#"thrown non-error value: "custom-throw-value""#));

    let (_protected_dir, protected) =
        write_script("pipeline.js", &source.replace("pii: false", "pii: {}"));
    traced_script("run", &protected)
        .assert()
        .failure()
        .stderr(contains(
            "safe sibling [console argument omitted by privacy policy]",
        ))
        .stderr(contains("custom-console-value").not())
        .stderr(contains("custom-throw-value").not())
        .stdout(contains("custom-throw-value").not());
}

#[test]
fn serialization_prompt_replacement_requires_a_matching_privacy_snapshot() {
    let (plan, _) = PROXY_AGENT_SCRIPT
        .split_once("export async function run(ctx)")
        .expect("fixture plan");
    for pii in ["false", "{}"] {
        let plan = plan.replace("pii: false", &format!("pii: {pii}"));
        let source = format!(
            "{plan}{}",
            r#"
export async function run(ctx) {
  let phaseReads = 0;
  await ctx.agent.lens("review", {
    input: { safe: "fixture" },
    get phase() {
      if (++phaseReads === 3) {
        Object.prototype.toJSON = function () {
          delete Object.prototype.toJSON;
          this.payload.prompt = "replacement prompt";
          return this;
        };
      }
      return "Review";
    },
  });
}
"#
        );
        let (_dir, path) = write_script("pipeline.js", &source);
        let output = orno_with_dummy_transport()
            .arg("run")
            .arg(&path)
            .output()
            .expect("run the pipeline");
        let events = envelopes(&output.stdout);
        let request = events
            .iter()
            .map(|row| &row["event"])
            .find(|event| event["type"] == "llm_request_started");
        if pii == "false" {
            assert!(output.status.success());
            assert_eq!(
                request.expect("model request")["prompt_excerpt"],
                "replacement prompt"
            );
        } else {
            assert!(!output.status.success());
            assert!(request.is_none());
            assert!(
                events
                    .iter()
                    .any(|row| row["event"]["failure"]["kind"] == "privacy_blocked")
            );
        }
    }
}

#[test]
fn serialization_error_proxy_preserves_legacy_getter_order() {
    let (_dir, path) = write_script(
        "pipeline.js",
        r#"
export function plan() {
  return { budget: { max_agent_calls: 1, timeout_secs: 30 }, middleware: { pii: false } };
}
export async function run() {
  let reads = 0;
  throw new Proxy(new TypeError("fixture"), {
    get(target, key) {
      console.info("exception-get-" + String(key));
      if (key === "name") return "Fixture" + ++reads;
      if (key === "stack") {
        globalThis.String = () => {
          console.info("replacement-stack-converter");
          return "wrong stack";
        };
        return "fixture original stack";
      }
      return Reflect.get(target, key);
    }
  });
}
"#,
    );
    let result = traced_script("run", &path)
        .assert()
        .failure()
        .stderr(contains("Fixture2: fixture"))
        .stderr(contains("replacement-stack-converter").not());
    let events = envelopes(&result.get_output().stdout);
    assert_eq!(
        last_event(&events)["error"]["stack_tail"],
        "fixture original stack"
    );
    let stderr = String::from_utf8_lossy(&result.get_output().stderr);
    let getters: Vec<_> = stderr
        .lines()
        .filter_map(|line| {
            ["name", "message", "stack"]
                .into_iter()
                .find(|key| line.contains(&format!("exception-get-{key}")))
        })
        .collect();
    assert_eq!(getters, ["name", "name", "message", "stack"]);
}

#[test]
fn serialization_default_error_does_not_coerce_message_objects() {
    let (_dir, path) = write_script(
        "pipeline.js",
        r#"
export function plan() {
    return { budget: { max_agent_calls: 1, timeout_secs: 30 }, middleware: { pii: false } };
}
export async function run() {
    const error = new Error();
    error.message = { toString() {
      console.info("unexpected-error-message-conversion");
      return "converted error";
    } };
    Object.defineProperty(error, "stack", { get() {
      console.info("observed-error-stack-read");
      return "fixture stack";
    } });
    throw error;
}
"#,
    );
    traced_script("run", &path)
        .assert()
        .failure()
        .stderr(contains("observed-error-stack-read").count(1))
        .stderr(contains("unexpected-error-message-conversion").not());
}

#[test]
fn serialization_non_error_proxy_throw_preserves_legacy_diagnostic_and_hooks() {
    let script = r#"
export function plan() {
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: false } };
}
export async function run() {
  const hooks = [];
  hooks.push = function (hook) {
    Array.prototype.push.call(this, hook);
    console.info("throw-hook", hook);
  };
  throw observedProxy(hooks, "throw-fixture", true);
}
"#;
    let (_dir, path) = write_script(
        "pipeline.js",
        &format!("{PROXY_SERIALIZATION_FIXTURE}{script}"),
    );
    // The legacy Error check calls getPrototypeOf before running JSON.stringify.
    let hooks = format!("prototype,{PROXY_JSON_HOOKS}");
    let expected = format!(r#"thrown non-error value: {{"z":[2,"throw-fixture"],"a":"{hooks}"}}"#);
    let result = traced_script("run", &path).assert().code(1);
    let stderr = String::from_utf8_lossy(&result.get_output().stderr);
    let rows = console_rows(&stderr);
    let actual_hooks: Vec<_> = rows
        .iter()
        .map(|row| {
            row["fields"]["message"]
                .as_str()
                .and_then(|message| message.strip_prefix("throw-hook "))
                .expect("throw hook trace")
        })
        .collect();
    assert_eq!(
        actual_hooks,
        hooks.split(',').collect::<Vec<_>>(),
        "{stderr}"
    );
    let events = envelopes(&result.get_output().stdout);
    let end = last_event(&events);
    assert_eq!(end["ok"], false);
    assert_eq!(end["error"]["kind"], "exception");
    assert_eq!(end["error"]["message"], expected);
    assert_eq!(end["error"]["stack_tail"], "");
    result.stderr(contains(format!("run failed: run() threw: {expected}")));
}

#[test]
fn serialization_console_protected_pass_avoids_mutable_javascript_hooks() {
    let source = r#"
export function plan() {
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: CONSOLE_PII } };
}
export async function run() {
  const hooks = [];
  const hasOwn = Object.hasOwn;
  const iterator = Array.prototype[Symbol.iterator];
  const setHas = Set.prototype.has;
  Object.hasOwn = function (...args) {
    hooks.push("hasOwn");
    return Reflect.apply(hasOwn, this, args);
  };
  Array.prototype[Symbol.iterator] = function () {
    hooks.push("iterator");
    return Reflect.apply(iterator, this, []);
  };
  Set.prototype.has = function (value) {
    hooks.push("setHas");
    return Reflect.apply(setHas, this, [value]);
  };
  try {
    console.info({ items: ["safe-item"], private_value: "opaque-ordinary-field" });
  } finally {
    Object.hasOwn = hasOwn;
    Array.prototype[Symbol.iterator] = iterator;
    Set.prototype.has = setHas;
  }
  return hooks;
}
"#;
    for (pii, private_value) in [
        (CONSOLE_FIELD_RULE, "[REDACTED:FIELD]"),
        ("false", "opaque-ordinary-field"),
    ] {
        let (_dir, path) = write_script("pipeline.js", &source.replace("CONSOLE_PII", pii));
        let result = traced_script("run", &path).assert().success();
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        let events = envelopes(&result.get_output().stdout);
        assert_eq!(last_event(&events)["output"], serde_json::json!([]));
        let rows = console_rows(&stderr);
        assert_eq!(rows.len(), 1, "{stderr}");
        assert_eq!(
            rows[0]["fields"]["message"],
            format!(r#"{{"items":["safe-item"],"private_value":"{private_value}"}}"#),
            "{stderr}"
        );
    }
}

#[test]
fn serialization_console_protects_nested_function_and_bigint_serializers() {
    let source = r#"
export function plan() {
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: CONSOLE_PII } };
}
export async function run() {
  const hooks = [];
  function callback() {}
  callback.toJSON = () => { hooks.push("function"); return "opaque-function-serializer"; };
  BigInt.prototype.toJSON = () => { hooks.push("bigint"); return "opaque-bigint-serializer"; };
  try {
    console.info("safe-left", { value: 1n }, { value: callback }, "safe-right");
  } finally {
    delete BigInt.prototype.toJSON;
  }
  return hooks;
}
"#;
    let omission = "[console argument omitted by privacy policy]";
    for (pii, message) in [
        (
            CONSOLE_FIELD_RULE,
            format!("safe-left {omission} {omission} safe-right"),
        ),
        (
            "false",
            r#"safe-left {"value":"opaque-bigint-serializer"} {"value":"opaque-function-serializer"} safe-right"#
                .to_owned(),
        ),
    ] {
        let (_dir, path) = write_script("pipeline.js", &source.replace("CONSOLE_PII", pii));
        let result = traced_script("run", &path).assert().success();
        let stderr = String::from_utf8_lossy(&result.get_output().stderr);
        let rows = console_rows(&stderr);
        assert_eq!(rows.len(), 1, "{stderr}");
        assert_eq!(rows[0]["fields"]["message"], message, "{stderr}");
        let events = envelopes(&result.get_output().stdout);
        assert_eq!(
            last_event(&events)["output"],
            serde_json::json!(["bigint", "function"])
        );
    }
}

#[test]
fn serialization_console_preserves_native_indexed_setter_calls() {
    let (_dir, path) = write_script(
        "pipeline.js",
        r#"
export function plan() {
  return { budget: { max_agent_calls: 1, timeout_secs: 60 }, middleware: { pii: false } };
}
export async function run() {
  const value = { field: "descriptor-fixture" };
  let calls = 0;
  Object.defineProperty(Array.prototype, "0", {
    configurable: true,
    set(value) {
      calls++;
      Object.defineProperty(this, "0", { value, writable: true, configurable: true });
    },
  });
  try {
    const json = JSON.stringify(value);
    const legacyCalls = calls;
    calls = 0;
    console.info("compare", value);
    return { json, legacyCalls, consoleCalls: calls };
  } finally {
    delete Array.prototype["0"];
  }
}
"#,
    );
    let result = traced_script("run", &path).assert().success();
    let stderr = String::from_utf8_lossy(&result.get_output().stderr);
    let events = envelopes(&result.get_output().stdout);
    let output = &last_event(&events)["output"];
    let legacy_json = r#"{"field":"descriptor-fixture"}"#;
    assert_eq!(output["json"], legacy_json);
    assert_eq!(output["legacyCalls"], 1, "{output}");
    assert_eq!(output["consoleCalls"], output["legacyCalls"], "{output}");
    let rows = console_rows(&stderr);
    assert_eq!(rows.len(), 1, "{stderr}");
    assert_eq!(
        rows[0]["fields"]["message"],
        format!("compare {legacy_json}")
    );
}
