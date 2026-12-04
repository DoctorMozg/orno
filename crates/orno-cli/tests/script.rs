//! `orno validate` / `orno plan` on JS pipeline files.

use assert_cmd::Command;
use predicates::prelude::*;
use predicates::str::contains;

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
    serde_json::from_str::<serde_json::Value>(&stdout)
        .expect("stdout is exactly one JSON document");
    // console.info in plan() goes to the stderr tracing stream.
    assert!(stderr.contains("planning ticket"), "{stderr}");
    assert!(stderr.contains("\"js.level\":\"info\""), "{stderr}");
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
fn undeclared_env_access_fails_naming_the_variable() {
    orno()
        .args([
            "validate",
            &fixture("invalid/undeclared_env.js"),
            "-e",
            "DECLARED=1",
        ])
        .assert()
        .failure()
        .stderr(contains("OTHER").and(contains("not declared")));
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
fn zero_budget_is_rejected_with_the_field_path() {
    orno()
        .args(["validate", &fixture("invalid/bad_budget.js")])
        .assert()
        .failure()
        .stderr(contains("budget.max_agent_calls"));
}

#[test]
fn import_outside_the_pipeline_directory_is_rejected() {
    orno()
        .args(["validate", &fixture("invalid/import_escape.js")])
        .assert()
        .failure()
        .stderr(contains("../valid/lib/policy.js").and(contains("outside the pipeline directory")));
}

#[test]
fn secret_handle_in_a_prompt_is_rejected_with_the_field_path() {
    orno()
        .args(["validate", &fixture("invalid/secret_in_prompt.js")])
        .assert()
        .failure()
        .stderr(contains("agents.a.system").and(contains("secret handles go in agent headers")));
}

#[test]
fn undeclared_secret_is_rejected() {
    orno()
        .args(["validate", &fixture("invalid/undeclared_secret.js")])
        .assert()
        .failure()
        .stderr(contains("MISSING").and(contains("not declared")));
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
fn unknown_provider_is_rejected_with_the_known_list() {
    orno()
        .args(["validate", &fixture("invalid/unknown_provider.js")])
        .assert()
        .failure()
        .stderr(
            contains("agent `a`")
                .and(contains("opneai"))
                .and(contains("openrouter")),
        );
}

#[test]
fn file_tool_without_roots_is_rejected() {
    orno()
        .args(["validate", &fixture("invalid/read_without_roots.js")])
        .assert()
        .failure()
        .stderr(
            contains("agent `a`")
                .and(contains("`Read`"))
                .and(contains("roots")),
        );
}

#[test]
fn a_throwing_plan_reports_its_message() {
    orno()
        .args(["plan", &fixture("invalid/throws.js")])
        .assert()
        .failure()
        .stderr(contains("plan blew up"));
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
    let dir = tempfile::tempdir().expect("tempdir");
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
        on_parse_error: "fail" }},
    }} }},
    commands: {{ {commands} }},
  }};
}}
export async function run(ctx) {{ {body} }}
"#
    );
    let path = dir.path().join("pipeline.js");
    std::fs::write(&path, source).expect("write script");
    (dir, path)
}

fn envelopes(stdout: &[u8]) -> Vec<serde_json::Value> {
    String::from_utf8(stdout.to_vec())
        .expect("utf8")
        .lines()
        .map(|line| serde_json::from_str(line).expect("every stdout line is one envelope"))
        .collect()
}

fn last_event(envelopes: &[serde_json::Value]) -> &serde_json::Value {
    &envelopes.last().expect("some events")["event"]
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

#[test]
fn fanned_out_commands_overlap_unless_max_parallel_is_one() {
    let (_dir, path) = script_file(
        "nap: { argv: [\"sleep\", \"1\"] }",
        "await Promise.all([ctx.cmd.nap(), ctx.cmd.nap()]); return 1;",
    );
    let path = path.to_str().expect("utf8 path");

    let started = std::time::Instant::now();
    orno_with_dummy_transport()
        .args(["run", path])
        .assert()
        .success();
    let parallel = started.elapsed();

    let started = std::time::Instant::now();
    orno_with_dummy_transport()
        .args(["run", path, "--max-parallel", "1"])
        .assert()
        .success();
    let serial = started.elapsed();

    assert!(
        parallel < std::time::Duration::from_millis(1900),
        "{parallel:?}"
    );
    assert!(serial >= std::time::Duration::from_secs(2), "{serial:?}");
}

#[cfg(unix)]
#[test]
fn sigint_ends_a_script_run_with_130_and_a_closing_event() {
    use std::io::BufRead as _;
    use std::process::{Command as StdCommand, Stdio};
    use std::time::{Duration, Instant};

    let (_dir, path) = script_file(
        "nap: { argv: [\"sleep\", \"30\"] }",
        "await ctx.cmd.nap(); return 1;",
    );
    let mut child = StdCommand::new(assert_cmd::cargo::cargo_bin("orno"))
        .args(["run", path.to_str().expect("utf8 path")])
        .env("ORNO_TEST_LLM_TRANSPORT", "dummy")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn orno");
    let mut lines = std::io::BufReader::new(child.stdout.take().expect("piped")).lines();
    let mut seen = String::new();
    for line in lines.by_ref() {
        let line = line.expect("read stdout");
        seen.push_str(&line);
        seen.push('\n');
        if line.contains(r#""type":"node_started""#) {
            break;
        }
    }

    let killed = StdCommand::new("kill")
        .args(["-INT", &child.id().to_string()])
        .status()
        .expect("kill");
    assert!(killed.success());
    seen.extend(lines.map(|l| l.expect("read stdout") + "\n"));

    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            break status;
        }
        assert!(Instant::now() < deadline, "orno ignored SIGINT: {seen}");
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(status.code(), Some(130), "{seen}");
    assert!(
        seen.contains(r#""type":"run_finished""#) && seen.contains("<interrupted>"),
        "{seen}"
    );
}
