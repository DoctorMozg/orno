//! Smoke-level CLI integration tests.

use std::io::Write;

use assert_cmd::Command;
use predicates::prelude::*;
use predicates::str::contains;

/// Provider key env vars stripped from every child so no test can reach a
/// live, billed LLM with the developer's credentials.
const PROVIDER_KEY_ENVS: [&str; 3] = ["OPENAI_API_KEY", "ANTHROPIC_API_KEY", "OPENROUTER_API_KEY"];

fn orno() -> Command {
    let mut cmd = Command::cargo_bin("orno").expect("orno binary should build");
    for name in PROVIDER_KEY_ENVS {
        cmd.env_remove(name);
    }
    cmd
}

/// Without the feature the binary ignores `ORNO_TEST_LLM_TRANSPORT`, so fail
/// with the fix instead of a confusing missing-key error.
#[cfg(not(feature = "test-transport"))]
fn require_test_transport() {
    panic!(
        "this test needs the fake LLM transport: run with `--features test-transport` (or `--all-features`)"
    );
}

#[cfg(feature = "test-transport")]
fn require_test_transport() {}

/// `orno` with the deterministic `DummyTransport`; the var name mirrors
/// `run.rs::TEST_TRANSPORT_ENV`.
fn orno_with_dummy_transport() -> Command {
    require_test_transport();
    let mut cmd = orno();
    cmd.env("ORNO_TEST_LLM_TRANSPORT", "dummy");
    cmd
}

/// `orno` with `ScriptedTransport` answering from the JSON array at `tape`.
fn orno_with_scripted_transport(tape: &std::path::Path) -> Command {
    require_test_transport();
    let mut cmd = orno();
    cmd.env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", tape);
    cmd
}

fn write_pipeline(yaml: &str) -> tempfile::NamedTempFile {
    let mut file = tempfile::NamedTempFile::new().expect("tempfile");
    file.write_all(yaml.as_bytes()).expect("write");
    file.flush().expect("flush");
    file
}

#[test]
fn prints_version() {
    orno().arg("--version").assert().success();
}

#[test]
fn validates_example_pipeline() {
    orno()
        .args(["validate", "../../examples/hello/pipeline.yaml"])
        .assert()
        .success()
        .stdout(contains("ok: version=1 nodes=1"));
}

#[test]
fn validates_scoped_state_example() {
    // The scoped-state example exercises `SetState` +
    // `allow_context_writes: true` + a downstream shell node that
    // templates `nodes.<id>.state.<key>`. Validation is enough here —
    // the happy-path runtime behavior is covered by unit tests in
    // `orno-core`, and running the example end-to-end would require a
    // live LLM key (DummyTransport can't script tool calls).
    orno()
        .args(["validate", "../../examples/scoped-state/pipeline.yaml"])
        .assert()
        .success()
        .stdout(contains("ok: version=1 nodes=2"));
}

#[test]
fn run_emits_lifecycle_events() {
    let assert = orno_with_dummy_transport()
        .args(["run", "../../examples/hello/pipeline.yaml"])
        .assert()
        .success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    // Lifecycle events are NDJSON; we look for the literal type discriminants.
    assert!(
        stdout.contains(r#""type":"run_started""#),
        "stdout: {stdout}"
    );
    assert!(
        stdout.contains(r#""type":"node_started""#),
        "stdout: {stdout}"
    );
    assert!(
        stdout.contains(r#""type":"run_finished""#),
        "stdout: {stdout}"
    );
    // Agent nodes must bracket their transport call with LLM events.
    assert!(
        stdout.contains(r#""type":"llm_request_started""#),
        "stdout: {stdout}"
    );
    assert!(
        stdout.contains(r#""type":"llm_response_received""#),
        "stdout: {stdout}"
    );
}

#[test]
fn schema_prints_valid_json() {
    let assert = orno().arg("schema").assert().success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    let _unused: serde_json::Value =
        serde_json::from_str(&stdout).expect("schema must be valid JSON");
}

#[test]
fn run_shell_node_executes_command() {
    let yaml = r"
version: 1
nodes:
  - id: greet
    kind: shell
    command: echo
    args: [hi]
";
    let file = write_pipeline(yaml);
    let assert = orno()
        .args(["run", file.path().to_str().unwrap()])
        .assert()
        .success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    assert!(
        stdout.contains(r#""type":"node_finished""#) && stdout.contains(r#""node_id":"greet""#),
        "expected node_finished for greet: {stdout}",
    );
    // Two ok:true events (node_finished + run_finished) prove the child
    // spawned and exited cleanly and the aggregate run agrees. A single
    // occurrence would be ambiguous (schema_version:1 also contains ":1",
    // future schema fields may ship stray "ok":true literals).
    let successes = stdout.matches(r#""ok":true"#).count();
    assert!(
        successes >= 2,
        "expected at least 2 ok:true occurrences (node + run), got {successes}: {stdout}",
    );
}

#[cfg(unix)]
#[test]
fn run_shell_node_nonzero_exit_reports_failure() {
    let yaml = r#"
version: 1
nodes:
  - id: fail_node
    kind: shell
    command: "false"
"#;
    let file = write_pipeline(yaml);
    // The CLI exits non-zero whenever the run reports
    // `ok: false`, so a downstream `orno run … && next-step` short-
    // circuits without inspecting NDJSON. The stream-level `ok:false`
    // assertions still hold.
    let assert = orno()
        .args(["run", file.path().to_str().unwrap()])
        .assert()
        .failure();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    assert!(
        stdout.contains(r#""ok":false"#),
        "expected ok:false: {stdout}",
    );
    // Both the failing node_finished and the aggregate run_finished
    // should carry ok:false.
    let failures = stdout.matches(r#""ok":false"#).count();
    assert!(
        failures >= 2,
        "expected at least 2 ok:false occurrences (node + run), got {failures}: {stdout}",
    );
}

#[cfg(unix)]
#[test]
fn run_two_node_pipeline_failure_propagates_skip() {
    let yaml = r#"
version: 1
nodes:
  - id: fail_node
    kind: shell
    command: "false"
  - id: downstream
    kind: shell
    command: echo
    args: [should-not-run]
    needs: [fail_node]
"#;
    let file = write_pipeline(yaml);
    // Any failed node propagates to a non-zero process exit.
    let assert = orno()
        .args(["run", file.path().to_str().unwrap()])
        .assert()
        .failure();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();

    assert!(
        stdout.contains(r#""node_id":"fail_node""#),
        "fail_node must appear in stream: {stdout}",
    );
    assert!(
        stdout.contains(r#""type":"node_skipped""#),
        "expected node_skipped event: {stdout}",
    );
    assert!(
        stdout.contains(r#""node_id":"downstream""#),
        "downstream must appear: {stdout}",
    );
    assert!(
        stdout.contains(r#""kind":"dependency_failed""#)
            && stdout.contains(r#""upstream":"fail_node""#),
        "expected SkipReason::DependencyFailed{{upstream:\"fail_node\"}}: {stdout}",
    );

    // Negative assertions: downstream was skipped, not executed.
    let lines: Vec<&str> = stdout.lines().collect();
    let downstream_started = lines
        .iter()
        .any(|l| l.contains(r#""type":"node_started""#) && l.contains(r#""node_id":"downstream""#));
    let downstream_finished = lines.iter().any(|l| {
        l.contains(r#""type":"node_finished""#) && l.contains(r#""node_id":"downstream""#)
    });
    assert!(
        !downstream_started,
        "downstream must not have node_started: {stdout}",
    );
    assert!(
        !downstream_finished,
        "downstream must not have node_finished: {stdout}",
    );
    // echo never ran, so its argv entry cannot have reached stdout.
    assert!(
        !stdout.contains("should-not-run"),
        "echo should not have run: {stdout}",
    );
}

#[test]
fn run_template_render_error_fails_node_and_run() {
    // A template that compiles but cannot render (unset env var) must not
    // panic or silently render — `dispatch_node` surfaces
    // `PipelineError::Template` as a node failure. Syntax errors never get
    // this far: load-time validation rejects them.
    let yaml = r#"
version: 1
nodes:
  - id: bad_template
    kind: shell
    command: "{{ env.ORNO_TEST_UNSET_VAR }}"
"#;
    let file = write_pipeline(yaml);
    // Template render failure surfaces as a non-zero process
    // exit (not just a stream-level `ok:false`).
    let assert = orno()
        .args(["run", file.path().to_str().unwrap()])
        .assert()
        .failure();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    assert!(
        stdout.contains(r#""type":"node_finished""#)
            && stdout.contains(r#""node_id":"bad_template""#),
        "expected node_finished for bad_template: {stdout}",
    );
    // Template render failure collapses to ok:false on the node and the
    // aggregate run.
    let failures = stdout.matches(r#""ok":false"#).count();
    assert!(
        failures >= 2,
        "expected at least 2 ok:false occurrences (node + run), got {failures}: {stdout}",
    );
    let failure = node_finished_failure(&stdout, "bad_template");
    assert_eq!(failure["kind"], "template_render_failed", "{failure}");
    let error = failure["error"].as_str().unwrap_or_default();
    assert!(
        error.contains("ORNO_TEST_UNSET_VAR") || error.contains("undefined"),
        "render error must carry the minijinja cause: {error}",
    );
}

/// The `event.failure` object of the `node_finished` envelope for `node_id`.
fn node_finished_failure(stdout: &str, node_id: &str) -> serde_json::Value {
    stdout
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .find(|env| env["event"]["type"] == "node_finished" && env["event"]["node_id"] == node_id)
        .map_or_else(
            || panic!("no node_finished for `{node_id}`: {stdout}"),
            |env| env["event"]["failure"].clone(),
        )
}

#[test]
fn agent_iteration_limit_reports_typed_failure() {
    // A strictness termination must reach the wire as its typed failure,
    // not the generic `executor_error` fallback.
    let yaml = r#"
version: 1
agents:
  a:
    model: openai/gpt-5
    provider: openrouter
    allowed_tools: [SetState]
    policy:
      max_iterations: 1
      max_total_tokens: 10000
      max_tool_calls: 5
      max_subagent_depth: 0
      allow_mutations: false
      allow_network: false
      allow_context_writes: true
      on_parse_error: fail
nodes:
  - id: n
    kind: agent
    agent: a
    initial_prompt: "loop"
"#;
    let pipeline = write_pipeline(yaml);
    let tape = write_pipeline(
        &serde_json::json!([{
            "content": "",
            "finish_reason": "tool_calls",
            "usage": null,
            "tool_calls": [{"call_id": "c1", "fn_name": "SetState",
                "fn_arguments": {"key": "a", "value": 1}}]
        }])
        .to_string(),
    );

    let assert = orno_with_scripted_transport(tape.path())
        .args(["run", pipeline.path().to_str().unwrap()])
        .assert()
        .failure();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    let failure = node_finished_failure(&stdout, "n");
    assert_eq!(failure["kind"], "iteration_limit_exceeded", "{failure}");
    assert_eq!(failure["max_iterations"], 1, "{failure}");
}

#[test]
fn run_template_renders_vars_into_shell_args() {
    // End-to-end templating: both `command` and an `args` entry are
    // `{{ vars.* }}` expressions. If templating failed silently (e.g.
    // vars never reached the template context), `command` would render
    // as the empty string, `Command::spawn` would return ENOENT, and the
    // node would report `ok: false`. Successful `ok: true` therefore
    // proves the rendered `echo` and `world` reached the child process.
    //
    // The shell-captured stdout ("hello world") is not re-emitted into
    // the lifecycle event stream today, so we cannot assert on it as a
    // substring of the NDJSON output.
    let yaml = r#"
version: 1
vars:
  cmd: echo
  arg: world
nodes:
  - id: greet
    kind: shell
    command: "{{ vars.cmd }}"
    args: [hello, "{{ vars.arg }}"]
"#;
    let file = write_pipeline(yaml);
    let assert = orno()
        .args(["run", file.path().to_str().unwrap()])
        .assert()
        .success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    assert!(
        stdout.contains(r#""type":"node_finished""#) && stdout.contains(r#""node_id":"greet""#),
        "expected node_finished for greet: {stdout}",
    );
    // Two ok:true events (node_finished + run_finished) prove both the
    // render and the spawn succeeded.
    let successes = stdout.matches(r#""ok":true"#).count();
    assert!(
        successes >= 2,
        "expected at least 2 ok:true occurrences (node + run), got {successes}: {stdout}",
    );
}

#[test]
fn plan_hello_yaml_emits_plan_outputs() {
    // `orno plan` enumerates the DAG without executing — every node
    // surfaces a `plan_node` event and the run closes with a single
    // `plan_summary`. The example pipeline declares one agent node `greet`
    // (see `examples/hello/pipeline.yaml`).
    let assert = orno()
        .args(["plan", "../../examples/hello/pipeline.yaml"])
        .assert()
        .success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    assert!(
        stdout.contains(r#""type":"plan_node""#),
        "expected at least one plan_node: {stdout}",
    );
    assert!(
        stdout.contains(r#""type":"plan_summary""#),
        "expected plan_summary: {stdout}",
    );
    assert!(
        stdout.contains(r#""greet""#),
        "expected agent node id `greet` from hello.yaml: {stdout}",
    );
}

#[test]
fn plan_cyclic_pipeline_exits_nonzero() {
    // Two-node cycle a→b→a must fail DAG validation. Kahn's algorithm
    // surfaces the unvisited remainder; the CLI should propagate that as
    // a non-zero exit.
    let yaml = r#"
version: 1
nodes:
  - id: a
    kind: shell
    command: "true"
    needs: [b]
  - id: b
    kind: shell
    command: "true"
    needs: [a]
"#;
    let file = write_pipeline(yaml);
    let assert = orno()
        .args(["plan", file.path().to_str().unwrap()])
        .assert()
        .failure();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    let stderr = String::from_utf8(assert.get_output().stderr.clone()).unwrap();
    assert!(
        stdout.to_lowercase().contains("cycle") || stderr.to_lowercase().contains("cycle"),
        "expected cycle in stdout or stderr.\nstdout: {stdout}\nstderr: {stderr}",
    );
}

#[test]
fn plan_shell_only_pipeline_produces_summary() {
    // No agent nodes means no LLM transport is needed. The summary must
    // count both shell nodes.
    let yaml = r#"
version: 1
nodes:
  - id: first
    kind: shell
    command: "echo hello"
  - id: second
    kind: shell
    command: "echo world"
    needs: [first]
"#;
    let file = write_pipeline(yaml);
    let assert = orno()
        .args(["plan", file.path().to_str().unwrap()])
        .assert()
        .success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    assert!(
        stdout.contains(r#""type":"plan_summary""#),
        "expected plan_summary: {stdout}",
    );
    assert!(
        stdout.contains(r#""total_nodes":2"#),
        "expected total_nodes:2 in plan_summary: {stdout}",
    );
}

#[test]
fn record_bundle_then_replay_exits_success() {
    // Round-trip: record a bundle from a live `run`, then feed that
    // bundle back through `replay` and assert the replayed run reaches
    // `run_finished`. The DummyTransport keeps the recorded LLM
    // interactions deterministic so replay matches the recording.
    let tmp = tempfile::NamedTempFile::new().expect("tempfile");
    let bundle_path = tmp.path().to_str().expect("utf8 bundle path");

    orno_with_dummy_transport()
        .args([
            "run",
            "../../examples/hello/pipeline.yaml",
            "--record-bundle",
            bundle_path,
        ])
        .assert()
        .success();

    let assert = orno_with_dummy_transport()
        .args(["replay", bundle_path])
        .assert()
        .success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    assert!(
        stdout.contains(r#""type":"run_finished""#),
        "expected run_finished after replay: {stdout}",
    );
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one record-then-replay scenario with its inline pipeline and tape"
)]
fn replay_keeps_recorded_mutation_policy_without_touching_the_host() {
    // A recorded Write must replay as allowed (not denied) so the next LLM
    // request hashes to the recorded key, yet replay must not write the file.
    let dir = tempfile::tempdir().expect("tempdir");
    let target = dir.path().join("out.txt");
    let yaml = format!(
        r#"
version: 1
agents:
  a:
    model: openai/gpt-5
    provider: openrouter
    allowed_tools: [Write]
    policy:
      max_iterations: 3
      max_total_tokens: 10000
      max_tool_calls: 2
      max_subagent_depth: 0
      allow_mutations: true
      allow_network: false
      roots: ["{root}"]
      on_parse_error: fail
nodes:
  - id: n
    kind: agent
    agent: a
    initial_prompt: "write it"
"#,
        root = dir.path().display()
    );
    let pipeline = write_pipeline(&yaml);
    let tape = write_pipeline(
        &serde_json::json!([
            {
                "content": "",
                "finish_reason": "tool_calls",
                "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
                "tool_calls": [{"call_id": "c1", "fn_name": "Write",
                    "fn_arguments": {"path": target.to_str().unwrap(), "content": "hello"}}]
            },
            {"content": "done", "finish_reason": "stop",
             "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}}
        ])
        .to_string(),
    );
    let bundle = dir.path().join("bundle.ndjson");

    orno_with_scripted_transport(tape.path())
        .args([
            "run",
            pipeline.path().to_str().unwrap(),
            "--record-bundle",
            bundle.to_str().unwrap(),
        ])
        .assert()
        .success();
    assert_eq!(std::fs::read_to_string(&target).unwrap(), "hello");
    std::fs::remove_file(&target).unwrap();

    let assert = orno()
        .args(["replay", bundle.to_str().unwrap()])
        .assert()
        .success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    assert!(
        !stdout.contains(r#""type":"tool_denied""#),
        "stdout: {stdout}"
    );
    assert!(!target.exists(), "replay must answer Write from the tape");
}

const ENV_AND_SECRET_PIPELINE: &str = r#"
version: 1
vars:
  region: "{{ env.REGION }}"
secrets: [API_TOKEN]
agents:
  a:
    model: openai/gpt-5
    provider: openrouter
    allowed_tools: []
    policy:
      max_iterations: 1
      max_total_tokens: 1000
      max_tool_calls: 0
      max_subagent_depth: 0
      allow_mutations: false
      allow_network: false
      on_parse_error: fail
nodes:
  - id: ask
    kind: agent
    agent: a
    initial_prompt: "region={{ vars.region }} stage={{ env.STAGE }} token={{ secrets.API_TOKEN }}"
"#;

#[test]
fn replay_renders_env_vars_and_secret_prompts_without_the_original_env() {
    // `vars` and the prompt read `env.*` and `secrets.*`; replay runs in
    // a bare environment and must still hit the recorded LLM entry,
    // which was keyed with the secret already masked.
    let pipeline = write_pipeline(ENV_AND_SECRET_PIPELINE);
    let dir = tempfile::tempdir().expect("tempdir");
    let bundle = dir.path().join("bundle.ndjson");

    orno_with_dummy_transport()
        .env("API_TOKEN", "tok-secret-value-123")
        .args([
            "run",
            pipeline.path().to_str().unwrap(),
            "-e",
            "REGION=eu-west",
            "-e",
            "STAGE=prod",
            "--record-bundle",
            bundle.to_str().unwrap(),
        ])
        .assert()
        .success();

    let recorded = std::fs::read_to_string(&bundle).expect("bundle");
    assert!(
        !recorded.contains("tok-secret-value-123"),
        "bundle leaks the secret: {recorded}"
    );

    let assert = orno()
        .args(["replay", bundle.to_str().unwrap()])
        .assert()
        .success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    assert!(
        stdout.contains(r#""type":"run_finished""#) && stdout.contains(r#""ok":true"#),
        "replay must finish ok: {stdout}",
    );
    assert!(
        stdout.contains("region=eu-west stage=prod token=***"),
        "replayed prompt must be rendered from the recorded namespaces: {stdout}",
    );
}

const SET_STATE_PIPELINE: &str = r#"
version: 1
agents:
  writer:
    model: openai/gpt-5
    provider: openrouter
    allowed_tools: [SetState]
    policy:
      max_iterations: 3
      max_total_tokens: 10000
      max_tool_calls: 2
      max_subagent_depth: 0
      allow_mutations: false
      allow_network: false
      allow_context_writes: true
      on_parse_error: fail
  reader:
    model: openai/gpt-5
    provider: openrouter
    allowed_tools: []
    policy:
      max_iterations: 1
      max_total_tokens: 1000
      max_tool_calls: 0
      max_subagent_depth: 0
      allow_mutations: false
      allow_network: false
      on_parse_error: fail
nodes:
  - id: a
    kind: agent
    agent: writer
    initial_prompt: "store it"
  - id: b
    kind: agent
    agent: reader
    needs: [a]
    initial_prompt: "value={{ nodes.a.state.k }}"
"#;

#[test]
fn replay_restores_set_state_for_downstream_agent() {
    // Node `b` renders `a`'s state into its prompt, so replay must apply
    // the recorded SetState or `b` hashes to a key that was never recorded.
    let pipeline = write_pipeline(SET_STATE_PIPELINE);
    let usage =
        serde_json::json!({"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15});
    let tape = write_pipeline(
        &serde_json::json!([
            {
                "content": "",
                "finish_reason": "tool_calls",
                "usage": usage,
                "tool_calls": [{"call_id": "c1", "fn_name": "SetState",
                    "fn_arguments": {"key": "k", "value": "v42"}}]
            },
            {"content": "a done", "finish_reason": "stop", "usage": usage},
            {"content": "b done", "finish_reason": "stop", "usage": usage}
        ])
        .to_string(),
    );
    let dir = tempfile::tempdir().expect("tempdir");
    let bundle = dir.path().join("bundle.ndjson");

    orno_with_scripted_transport(tape.path())
        .args([
            "run",
            pipeline.path().to_str().unwrap(),
            "--record-bundle",
            bundle.to_str().unwrap(),
        ])
        .assert()
        .success();

    let output = orno()
        .args(["replay", bundle.to_str().unwrap()])
        .output()
        .expect("spawn orno replay");
    let stdout = String::from_utf8(output.stdout).unwrap();
    let b_prompt = stdout
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|env| env["event"]["type"] == "llm_request_started" && env["event"]["node_id"] == "b")
        .and_then(|env| env["event"]["prompt_excerpt"].as_str().map(str::to_owned));
    assert!(
        b_prompt.as_deref().is_some_and(|p| p.contains("value=v42")),
        "node b must see the replayed state, got {b_prompt:?}: {stdout}",
    );
    assert!(output.status.success(), "replay failed: {stdout}");
}

#[test]
fn replay_tool_tape_ignores_smaller_set_state_cap() {
    // SetState re-runs on replay; a smaller `--stderr-tail-bytes` on the
    // replay run must not turn a recorded write into `StateTooLarge`.
    let pipeline = write_pipeline(SET_STATE_PIPELINE);
    let usage =
        serde_json::json!({"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15});
    let tape = write_pipeline(
        &serde_json::json!([
            {
                "content": "",
                "finish_reason": "tool_calls",
                "usage": usage,
                "tool_calls": [{"call_id": "c1", "fn_name": "SetState",
                    "fn_arguments": {"key": "k", "value": "v".repeat(200)}}]
            },
            {"content": "a done", "finish_reason": "stop", "usage": usage},
            {"content": "b done", "finish_reason": "stop", "usage": usage}
        ])
        .to_string(),
    );
    let dir = tempfile::tempdir().expect("tempdir");
    let tool_tape = dir.path().join("tools.ndjson");

    orno_with_scripted_transport(tape.path())
        .args([
            "run",
            pipeline.path().to_str().unwrap(),
            "--record-tool-tape",
        ])
        .arg(&tool_tape)
        .assert()
        .success();

    let output = orno_with_scripted_transport(tape.path())
        .args([
            "run",
            pipeline.path().to_str().unwrap(),
            "--replay-tool-tape",
        ])
        .arg(&tool_tape)
        .args(["--stderr-tail-bytes", "16"])
        .output()
        .expect("spawn orno run");
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(
        output.status.success(),
        "replayed SetState must not hit the live cap: {stdout}"
    );
    assert_eq!(
        node_finished_failure(&stdout, "a"),
        serde_json::Value::Null,
        "{stdout}"
    );
}

#[test]
fn replay_missing_bundle_exits_nonzero() {
    // A non-existent bundle path is a hard error — the CLI must exit
    // non-zero and surface a readable diagnostic mentioning either the
    // operation ("reading bundle") or the OS-level cause ("No such file").
    let assert = orno()
        .args(["replay", "/tmp/orno_test_nonexistent_bundle_xyz.ndjson"])
        .assert()
        .failure();
    let stderr = String::from_utf8(assert.get_output().stderr.clone()).unwrap();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    let combined = format!("{stderr}{stdout}");
    assert!(
        combined.contains("reading bundle") || combined.contains("No such file"),
        "expected `reading bundle` or `No such file`.\nstdout: {stdout}\nstderr: {stderr}",
    );
}

#[test]
fn validate_unknown_tool_exits_nonzero() {
    // Tool allowlist names a builtin that doesn't exist. `validate`
    // should fail and the diagnostic must name the offending tool so the
    // user can find the typo.
    let yaml = r#"
version: 1
agents:
  worker:
    model: gpt-4o
    provider: openrouter
    allowed_tools: ["UnknownMagicTool"]
    policy:
      max_iterations: 3
      max_total_tokens: 10000
      max_tool_calls: 5
      max_subagent_depth: 0
      allow_mutations: false
      allow_network: false
      on_parse_error: fail
nodes:
  - id: run
    kind: agent
    agent: worker
    initial_prompt: "hello"
"#;
    let file = write_pipeline(yaml);
    let assert = orno()
        .args(["validate", file.path().to_str().unwrap()])
        .assert()
        .failure();
    let stderr = String::from_utf8(assert.get_output().stderr.clone()).unwrap();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    let combined = format!("{stderr}{stdout}");
    assert!(
        combined.contains("UnknownMagicTool"),
        "expected diagnostic to name `UnknownMagicTool`.\nstdout: {stdout}\nstderr: {stderr}",
    );
}

#[test]
fn validate_undeclared_agent_reference_exits_nonzero() {
    // Node references an agent name that isn't in the top-level `agents`
    // map. Validation must reject the pipeline and name the missing key.
    let yaml = r#"
version: 1
nodes:
  - id: run
    kind: agent
    agent: ghost_agent
    initial_prompt: "hello"
"#;
    let file = write_pipeline(yaml);
    let assert = orno()
        .args(["validate", file.path().to_str().unwrap()])
        .assert()
        .failure();
    let stderr = String::from_utf8(assert.get_output().stderr.clone()).unwrap();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    let combined = format!("{stderr}{stdout}");
    assert!(
        combined.contains("ghost_agent"),
        "expected diagnostic to name `ghost_agent`.\nstdout: {stdout}\nstderr: {stderr}",
    );
}

#[test]
fn validate_subagent_reference_to_unknown_agent_exits_nonzero() {
    // `subagent.<name>` in `allowed_tools` must point at a real agent
    // declared in the `agents` map. A dangling reference fails validation
    // and the diagnostic must name the missing agent.
    let yaml = r#"
version: 1
agents:
  main:
    model: gpt-4o
    provider: openrouter
    allowed_tools: ["subagent.nonexistent"]
    policy:
      max_iterations: 3
      max_total_tokens: 10000
      max_tool_calls: 5
      max_subagent_depth: 1
      allow_mutations: false
      allow_network: false
      on_parse_error: fail
nodes:
  - id: run
    kind: agent
    agent: main
    initial_prompt: "hello"
"#;
    let file = write_pipeline(yaml);
    let assert = orno()
        .args(["validate", file.path().to_str().unwrap()])
        .assert()
        .failure();
    let stderr = String::from_utf8(assert.get_output().stderr.clone()).unwrap();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    let combined = format!("{stderr}{stdout}");
    assert!(
        combined.contains("nonexistent"),
        "expected diagnostic to name `nonexistent`.\nstdout: {stdout}\nstderr: {stderr}",
    );
}

#[test]
fn plan_shows_allow_context_writes() {
    // The `triager` agent in `examples/scoped-state/pipeline.yaml` opts
    // into scoped-state writes via `policy.allow_context_writes`.
    // `orno plan` must surface that gate as a serialized field on the
    // `plan_node` so a reviewer sees the elevated effect surface
    // without running the pipeline.
    let assert = orno()
        .args(["plan", "../../examples/scoped-state/pipeline.yaml"])
        .assert()
        .success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    assert!(
        stdout.contains(r#""allow_context_writes":true"#),
        "expected allow_context_writes:true for triager agent: {stdout}",
    );
}

#[test]
fn validate_effect_gate_mismatch_exits_nonzero() {
    // `SetState` carries `ToolEffect::ContextSelf` — listing
    // it without `allow_context_writes:true` is a silent runtime denial.
    // Validation promotes that into an explicit failure so the agent
    // never ships with a dead allowlist entry.
    let yaml = r#"
version: 1
agents:
  worker:
    model: gpt-4o
    provider: openrouter
    allowed_tools: ["SetState"]
    policy:
      max_iterations: 3
      max_total_tokens: 10000
      max_tool_calls: 5
      max_subagent_depth: 0
      allow_mutations: false
      allow_network: false
      allow_context_writes: false
      on_parse_error: fail
nodes:
  - id: run
    kind: agent
    agent: worker
    initial_prompt: "hello"
"#;
    let file = write_pipeline(yaml);
    let assert = orno()
        .args(["validate", file.path().to_str().unwrap()])
        .assert()
        .failure();
    let stderr = String::from_utf8(assert.get_output().stderr.clone()).unwrap();
    assert!(
        stderr.contains("SetState") && stderr.contains("allow_context_writes"),
        "expected diagnostic naming SetState + allow_context_writes: {stderr}",
    );
}

#[test]
fn validate_network_gate_mismatch_exits_nonzero() {
    // Symmetric to the SetState gate above: `WebFetch` requires
    // `allow_network:true`. A mismatch is an error, not a warning.
    let yaml = r#"
version: 1
agents:
  worker:
    model: gpt-4o
    provider: openrouter
    allowed_tools: ["WebFetch"]
    policy:
      max_iterations: 3
      max_total_tokens: 10000
      max_tool_calls: 5
      max_subagent_depth: 0
      allow_mutations: false
      allow_network: false
      on_parse_error: fail
nodes:
  - id: run
    kind: agent
    agent: worker
    initial_prompt: "hello"
"#;
    let file = write_pipeline(yaml);
    let assert = orno()
        .args(["validate", file.path().to_str().unwrap()])
        .assert()
        .failure();
    let stderr = String::from_utf8(assert.get_output().stderr.clone()).unwrap();
    assert!(
        stderr.contains("WebFetch") && stderr.contains("allow_network"),
        "expected diagnostic naming WebFetch + allow_network: {stderr}",
    );
}

#[test]
fn validate_domain_list_with_no_network_warns() {
    // `allowed_domains` with `allow_network:false` is dormant config —
    // never consulted, but not an error either. Validation must surface
    // it as a `warning:` line and still exit success.
    let yaml = r#"
version: 1
agents:
  worker:
    model: gpt-4o
    provider: openrouter
    allowed_tools: []
    policy:
      max_iterations: 3
      max_total_tokens: 10000
      max_tool_calls: 5
      max_subagent_depth: 0
      allow_mutations: false
      allow_network: false
      allowed_domains: ["example.com"]
      on_parse_error: fail
nodes:
  - id: run
    kind: agent
    agent: worker
    initial_prompt: "hello"
"#;
    let file = write_pipeline(yaml);
    let assert = orno()
        .args(["validate", file.path().to_str().unwrap()])
        .assert()
        .success();
    let stderr = String::from_utf8(assert.get_output().stderr.clone()).unwrap();
    assert!(
        stderr.contains("warning:") && stderr.contains("allow_network"),
        "expected `warning:` line referencing allow_network: {stderr}",
    );
}

#[test]
fn mcp_init_crash_emits_run_started_and_run_finished() {
    // When the MCP init step fails, the CLI owns the lifecycle pair —
    // `Engine::run` never reaches the DAG. Verifies the crash path
    // emits both `run_started` and `run_finished{ok:false}` around the
    // `mcp_server_crashed` envelope so a stream consumer sees a
    // well-bracketed run even when nothing executed.
    let yaml = r#"
version: 1
mcp_servers:
  broken:
    transport: stdio
    command: ["/nonexistent-mcp-server-xyz-12345"]
nodes:
  - id: noop
    kind: shell
    command: "true"
"#;
    let file = write_pipeline(yaml);
    let assert = orno_with_dummy_transport()
        .args(["run", file.path().to_str().unwrap()])
        .assert()
        .failure();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    assert!(
        stdout.contains(r#""type":"run_started""#),
        "expected run_started before MCP crash: {stdout}",
    );
    assert!(
        stdout.contains(r#""type":"mcp_server_crashed""#),
        "expected mcp_server_crashed: {stdout}",
    );
    assert!(
        stdout.contains(r#""type":"run_finished""#) && stdout.contains(r#""ok":false"#),
        "expected run_finished ok:false: {stdout}",
    );
}

#[test]
fn mcp_crash_event_omits_basic_auth_url() {
    let yaml = r#"
version: 1
secrets: [TOKEN]
mcp_servers:
  remote:
    transport: http
    url: "https://mcp.example/{{ secrets.TOKEN }}"
    auth:
      kind: basic
      user: u
      password: p
nodes:
  - id: noop
    kind: shell
    command: "true"
"#;
    let file = write_pipeline(yaml);
    let assert = orno()
        .env("TOKEN", "s3cr3tv")
        .args(["run", file.path().to_str().unwrap()])
        .assert()
        .failure();
    let output = assert.get_output();
    let stdout = String::from_utf8(output.stdout.clone()).unwrap();
    let stderr = String::from_utf8(output.stderr.clone()).unwrap();
    assert!(
        stdout.contains(r#""type":"mcp_server_crashed""#),
        "the failure must come from the MCP init path: {stdout}",
    );
    assert!(!stdout.contains("s3cr3tv"), "stdout: {stdout}");
    assert!(!stderr.contains("s3cr3tv"), "stderr: {stderr}");
}

#[cfg(unix)]
#[test]
fn run_sigint_exits_130_and_emits_run_finished() {
    // SIGINT must produce exit 130, a `RunFinished {ok:false,
    // failed_nodes:["<interrupted>"]}` envelope on stdout, and no panic.
    use std::time::Duration;

    let dir = tempfile::tempdir().expect("tempdir");
    let pid_file = PidFile(dir.path().join("sleep.pid"));
    let yaml = format!(
        r#"
version: 1
nodes:
  - id: long_sleep
    kind: shell
    command: sh
    args: ["-c", "echo $$ > '{}'; exec sleep 30"]
"#,
        pid_file.0.display()
    );
    let file = write_pipeline(&yaml);
    let (mut child, head, rest) = spawn_until_event(
        &["run", file.path().to_str().unwrap()],
        &[],
        "node_started",
        Duration::from_secs(10),
    );
    pid_file.wait_written(&mut child, Duration::from_secs(5));

    send_signal(&child, "-INT");

    // 10s watchdog: ~5s MCP grace + slack. Anything above is a real bug.
    let exit_status = wait_for_exit(&mut child, Duration::from_secs(10));
    let stdout = head + &rest.join().expect("stdout reader thread");

    assert_eq!(
        exit_status.code(),
        Some(130),
        "expected exit 130 on SIGINT: stdout=\n{stdout}",
    );
    assert!(
        stdout.contains(r#""type":"run_finished""#)
            && stdout.contains(r#""ok":false"#)
            && stdout.contains(r#""<interrupted>""#),
        "expected run_finished+ok:false+<interrupted>: {stdout}",
    );
}

/// Spawns `orno <args>` with extra `envs` and blocks until a stdout line contains
/// `"type":"<event_type>"`. Returns the child, the stdout read so far (the
/// matching line included), and a reader thread that yields the rest of
/// stdout once the child closes it. Kills the child and panics after `limit`
/// or when stdout ends without the event.
#[cfg(unix)]
fn spawn_until_event(
    args: &[&str],
    envs: &[(&str, &str)],
    event_type: &str,
    limit: std::time::Duration,
) -> (std::process::Child, String, std::thread::JoinHandle<String>) {
    use std::io::BufRead as _;
    use std::process::{Command as StdCommand, Stdio};

    let mut cmd = StdCommand::new(assert_cmd::cargo::cargo_bin("orno"));
    for name in PROVIDER_KEY_ENVS {
        cmd.env_remove(name);
    }
    let mut child = cmd
        .args(args)
        .envs(envs.iter().copied())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn orno");
    let stdout = child.stdout.take().expect("piped stdout");
    let needle = format!(r#""type":"{event_type}""#);
    let (seen_tx, seen_rx) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut lines = std::io::BufReader::new(stdout).lines();
        let mut head = String::new();
        for line in lines.by_ref() {
            let line = line.expect("read orno stdout");
            head.push_str(&line);
            head.push('\n');
            if line.contains(&needle) {
                drop(seen_tx.send(std::mem::take(&mut head)));
                break;
            }
        }
        // Without a match `head` still holds everything, so the caller's
        // panic message can show it.
        let rest: String = lines
            .map(|line| line.expect("read orno stdout") + "\n")
            .collect();
        head + &rest
    });

    match seen_rx.recv_timeout(limit) {
        Ok(head) => (child, head, reader),
        Err(err) => {
            drop(child.kill());
            drop(child.wait());
            let stdout = reader.join().unwrap_or_default();
            panic!("orno never emitted `{event_type}` within {limit:?} ({err}): stdout=\n{stdout}");
        },
    }
}

/// Delivers `signal` (e.g. `-INT`) via the platform `kill` binary, avoiding
/// a `nix` / `libc` dev-dep.
#[cfg(unix)]
fn send_signal(child: &std::process::Child, signal: &str) {
    let status = std::process::Command::new("kill")
        .args([signal, &child.id().to_string()])
        .status()
        .expect("invoke kill");
    assert!(status.success(), "kill {signal} must succeed");
}

/// Polls `child` until it exits; kills it and panics after `limit`.
#[cfg(unix)]
fn wait_for_exit(
    child: &mut std::process::Child,
    limit: std::time::Duration,
) -> std::process::ExitStatus {
    let deadline = std::time::Instant::now() + limit;
    loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            return status;
        }
        if std::time::Instant::now() >= deadline {
            drop(child.kill());
            panic!("orno did not exit within {limit:?} of the signal");
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

/// Pid file written by a shell node or a test MCP server. Dropping it
/// SIGKILLs that pid, so nothing outlives the test if orno leaked it.
#[cfg(unix)]
struct PidFile(std::path::PathBuf);

#[cfg(unix)]
impl PidFile {
    /// Waits until the shell has written its pid; kills `orno` and panics
    /// after `limit`.
    fn wait_written(&self, orno: &mut std::process::Child, limit: std::time::Duration) {
        let deadline = std::time::Instant::now() + limit;
        while !std::fs::read_to_string(&self.0).is_ok_and(|pid| pid.ends_with('\n')) {
            if std::time::Instant::now() >= deadline {
                drop(orno.kill());
                panic!("shell node never wrote its pid to {}", self.0.display());
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    }
}

#[cfg(unix)]
impl Drop for PidFile {
    fn drop(&mut self) {
        if let Ok(pid) = std::fs::read_to_string(&self.0) {
            drop(
                std::process::Command::new("kill")
                    .args(["-KILL", pid.trim()])
                    .stderr(std::process::Stdio::null())
                    .status(),
            );
        }
    }
}

#[cfg(unix)]
#[test]
fn run_sigterm_exits_143_and_emits_run_finished() {
    // CI runners and container runtimes stop jobs with SIGTERM, so it must
    // take the same drain path as SIGINT and exit 128 + 15.
    use std::time::Duration;

    let dir = tempfile::tempdir().expect("tempdir");
    let pid_file = PidFile(dir.path().join("sleep.pid"));
    let yaml = format!(
        r#"
version: 1
nodes:
  - id: long_sleep
    kind: shell
    command: sh
    args: ["-c", "echo $$ > '{}'; exec sleep 30"]
"#,
        pid_file.0.display()
    );
    let file = write_pipeline(&yaml);
    let (mut child, head, rest) = spawn_until_event(
        &["run", file.path().to_str().unwrap()],
        &[],
        "node_started",
        Duration::from_secs(10),
    );
    // `node_started` precedes the spawn; the pid proves the node is running.
    pid_file.wait_written(&mut child, Duration::from_secs(5));

    send_signal(&child, "-TERM");

    let exit_status = wait_for_exit(&mut child, Duration::from_secs(10));
    let stdout = head + &rest.join().expect("stdout reader thread");

    assert_eq!(
        exit_status.code(),
        Some(143),
        "expected exit 143 on SIGTERM, got {exit_status:?}: stdout=\n{stdout}",
    );
    assert!(
        stdout.contains(r#""type":"run_finished""#)
            && stdout.contains(r#""ok":false"#)
            && stdout.contains(r#""<interrupted>""#),
        "expected run_finished+ok:false+<interrupted>: {stdout}",
    );
}

/// A pipeline whose only MCP server cannot be spawned, so `run` fails at MCP
/// init unless an earlier step fails first.
const BROKEN_MCP_PIPELINE: &str = r#"
version: 1
mcp_servers:
  broken:
    transport: stdio
    command: ["/nonexistent-mcp-xyz"]
nodes:
  - id: noop
    kind: shell
    command: "true"
"#;

#[test]
fn record_tool_tape_conflict_fails_before_mcp_spawn() {
    let dir = tempfile::tempdir().expect("tempdir");
    let tape = dir.path().join("tools.ndjson");
    let original = b"{\"pre-existing\":true}\n";
    std::fs::write(&tape, original).expect("seed tool tape");
    let file = write_pipeline(BROKEN_MCP_PIPELINE);

    let assert = orno_with_dummy_transport()
        .args(["run", file.path().to_str().unwrap()])
        .arg("--record-tool-tape")
        .arg(&tape)
        .assert()
        .failure();
    let output = assert.get_output();
    let stdout = String::from_utf8(output.stdout.clone()).unwrap();
    let stderr = String::from_utf8(output.stderr.clone()).unwrap();

    assert!(
        !stdout.contains(r#""type":"mcp_server_starting""#),
        "the tape conflict must stop the run before any MCP server spawns: {stdout}",
    );
    assert!(
        stderr.contains("creating tool tape"),
        "the failure must name the tool tape: {stderr}",
    );
    assert_eq!(
        std::fs::read(&tape).expect("read tool tape"),
        original,
        "a tape orno did not create must be left untouched",
    );
}

#[test]
fn record_tape_is_removed_when_mcp_init_fails() {
    let dir = tempfile::tempdir().expect("tempdir");
    let tape = dir.path().join("t.ndjson");
    let file = write_pipeline(BROKEN_MCP_PIPELINE);
    let run = || {
        orno_with_dummy_transport()
            .args(["run", file.path().to_str().unwrap()])
            .arg("--record-tape")
            .arg(&tape)
            .assert()
            .failure()
    };

    run();
    assert!(
        !tape.exists(),
        "a run that failed before any node must not leave its record tape behind",
    );

    let second = run();
    let output = second.get_output();
    let stdout = String::from_utf8(output.stdout.clone()).unwrap();
    let stderr = String::from_utf8(output.stderr.clone()).unwrap();
    assert!(
        stdout.contains(r#""type":"mcp_server_crashed""#),
        "the rerun must fail at MCP init again: {stdout}",
    );
    assert!(
        !stderr.contains("creating record tape"),
        "the rerun must not trip over a leftover tape: {stderr}",
    );
}

#[test]
fn validate_rejects_name_in_both_pass_env_and_secrets() {
    let file = write_pipeline(
        r#"
version: 1
pass_env: [GH_TOKEN]
secrets: [GH_TOKEN]
nodes:
  - id: n
    kind: shell
    command: "true"
"#,
    );
    orno()
        .args(["validate", file.path().to_str().unwrap()])
        .assert()
        .failure()
        .stderr(contains("GH_TOKEN").and(contains("pass_env")));
}

#[test]
fn validates_self_review_example() {
    orno()
        .args(["validate", "../../examples/self-review/pipeline.yaml"])
        .assert()
        .success();
}

#[test]
fn provider_key_from_env_is_redacted_in_events() {
    // The key is never declared under `secrets:`; the CLI must still
    // redact it because the pipeline uses the `openai` provider.
    let key = "sk-live-provider-key-0123456789";
    let yaml = r#"
version: 1
agents:
  a:
    model: gpt-5
    provider: openai
    system: "s"
    allowed_tools: []
    policy:
      max_iterations: 1
      max_total_tokens: 1000
      max_tool_calls: 0
      max_subagent_depth: 0
      allow_mutations: false
      allow_network: false
      on_parse_error: fail
nodes:
  - id: n
    kind: agent
    agent: a
    initial_prompt: "hi"
"#;
    let pipeline = write_pipeline(yaml);
    let tape = write_pipeline(&format!(
        r#"[{{"content": "the key is {key}", "finish_reason": "stop"}}]"#
    ));
    let assert = orno_with_scripted_transport(tape.path())
        .env("OPENAI_API_KEY", key)
        .args(["run", pipeline.path().to_str().unwrap()])
        .assert()
        .success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    assert!(!stdout.contains(key), "provider key leaked: {stdout}");
    assert!(stdout.contains("the key is ***"), "stdout: {stdout}");
}

/// Minimal stdio MCP server that records the `TOKEN` env var it was
/// spawned with, then answers the handshake.
#[cfg(unix)]
const ENV_RECORDING_MCP: &str = r#"
import sys, json, os
with open(sys.argv[1], "w") as f:
    f.write(os.environ.get("TOKEN", "<unset>"))
for raw in sys.stdin:
    msg = json.loads(raw)
    m, mid = msg.get("method", ""), msg.get("id")
    if m == "initialize":
        res = {"protocolVersion": "2024-11-05", "capabilities": {}, "serverInfo": {"name": "f", "version": "0"}}
    elif m == "tools/list":
        res = {"tools": []}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": res}), flush=True)
"#;

#[cfg(unix)]
#[test]
fn mcp_stdio_env_secret_template_reaches_the_server() {
    let dir = tempfile::tempdir().expect("tempdir");
    let script = dir.path().join("server.py");
    let out = dir.path().join("token.txt");
    std::fs::write(&script, ENV_RECORDING_MCP).expect("write script");
    let yaml = format!(
        r#"
version: 1
secrets: [MCP_TOKEN]
mcp_servers:
  fake:
    transport: stdio
    command: ["python3", "{}", "{}"]
    env:
      TOKEN: "{{{{ secrets.MCP_TOKEN }}}}"
nodes:
  - id: n
    kind: shell
    command: "true"
"#,
        script.display(),
        out.display()
    );
    let pipeline = write_pipeline(&yaml);
    let assert = orno()
        .env("MCP_TOKEN", "real-mcp-token-value")
        .args(["run", pipeline.path().to_str().unwrap()])
        .assert()
        .success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    assert!(!stdout.contains("real-mcp-token-value"), "stdout: {stdout}");
    assert_eq!(
        std::fs::read_to_string(&out).expect("server recorded its env"),
        "real-mcp-token-value",
        "the server must receive the rendered secret, not the template",
    );
}

/// Stdio MCP server that writes its pid to `argv[1]`, ignores SIGTERM, and
/// lingers for 60s after stdin closes, so a graceful MCP drain always stalls.
#[cfg(unix)]
const STUBBORN_MCP: &str = r#"
import sys, json, os, signal, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
with open(sys.argv[1], "w") as f:
    f.write(f"{os.getpid()}\n")
for raw in sys.stdin:
    msg = json.loads(raw)
    m, mid = msg.get("method", ""), msg.get("id")
    if m == "initialize":
        res = {"protocolVersion": "2024-11-05", "capabilities": {}, "serverInfo": {"name": "f", "version": "0"}}
    elif m == "tools/list":
        res = {"tools": []}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": res}), flush=True)
time.sleep(60)
"#;

#[cfg(unix)]
#[test]
fn second_signal_skips_graceful_drain() {
    use std::time::{Duration, Instant};

    let dir = tempfile::tempdir().expect("tempdir");
    let script = dir.path().join("stubborn.py");
    std::fs::write(&script, STUBBORN_MCP).expect("write script");
    let mcp_pid = PidFile(dir.path().join("mcp.pid"));
    let sleep_pid = PidFile(dir.path().join("sleep.pid"));
    let yaml = format!(
        r#"
version: 1
mcp_servers:
  stubborn:
    transport: stdio
    command: ["python3", "{}", "{}"]
nodes:
  - id: long_sleep
    kind: shell
    command: sh
    args: ["-c", "echo $$ > '{}'; exec sleep 30"]
"#,
        script.display(),
        mcp_pid.0.display(),
        sleep_pid.0.display()
    );
    let file = write_pipeline(&yaml);
    let (mut child, head, rest) = spawn_until_event(
        &["run", file.path().to_str().unwrap()],
        &[],
        "node_started",
        Duration::from_secs(10),
    );
    mcp_pid.wait_written(&mut child, Duration::from_secs(5));
    sleep_pid.wait_written(&mut child, Duration::from_secs(5));

    let first_signal = Instant::now();
    send_signal(&child, "-INT");
    std::thread::sleep(Duration::from_millis(300));
    send_signal(&child, "-INT");
    let exit_status = wait_for_exit(&mut child, Duration::from_secs(15));
    let elapsed = first_signal.elapsed();
    let stdout = head + &rest.join().expect("stdout reader thread");

    assert_eq!(
        exit_status.code(),
        Some(130),
        "expected exit 130, got {exit_status:?}: stdout=\n{stdout}",
    );
    assert!(
        elapsed < Duration::from_secs(3),
        "the second SIGINT must skip the MCP drain, but exit took {elapsed:?}",
    );
}

/// Asserts `bundle` is framed by its header and trailer and that no
/// `orno-{llm,tool}-*.tmp` tape was left next to it.
#[cfg(unix)]
fn assert_complete_bundle(bundle: &std::path::Path, stdout: &str) {
    let recorded = std::fs::read_to_string(bundle)
        .unwrap_or_else(|e| panic!("bundle must be written on interrupt ({e}): stdout=\n{stdout}"));
    let lines: Vec<&str> = recorded.lines().collect();
    assert!(
        lines
            .first()
            .is_some_and(|l| l.contains(r#""type":"bundle_header""#)),
        "bundle: {recorded}",
    );
    assert!(
        lines
            .last()
            .is_some_and(|l| l.contains(r#""type":"bundle_trailer""#)),
        "bundle: {recorded}",
    );
    let leftover_tmps: Vec<String> = std::fs::read_dir(bundle.parent().expect("bundle dir"))
        .expect("read tempdir")
        .map(|entry| {
            entry
                .expect("dir entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .filter(|name| name.starts_with("orno-"))
        .collect();
    assert!(
        leftover_tmps.is_empty(),
        "tape tmps left behind: {leftover_tmps:?}"
    );
}

#[cfg(unix)]
#[test]
fn sigint_with_record_bundle_writes_bundle() {
    use std::time::Duration;

    require_test_transport();
    let dir = tempfile::tempdir().expect("tempdir");
    let bundle = dir.path().join("b.ndjson");
    let pid_file = PidFile(dir.path().join("sleep.pid"));
    let yaml = format!(
        r#"
version: 1
agents:
  greeter:
    model: openai/gpt-5
    provider: openrouter
    allowed_tools: []
    policy: {{max_iterations: 1, max_total_tokens: 1000, max_tool_calls: 0, max_subagent_depth: 0, allow_mutations: false, allow_network: false, on_parse_error: fail}}
nodes:
  - {{id: greet, kind: agent, agent: greeter, initial_prompt: "hi"}}
  - id: long_sleep
    kind: shell
    needs: [greet]
    command: sh
    args: ["-c", "echo $$ > '{}'; exec sleep 30"]
"#,
        pid_file.0.display()
    );
    let file = write_pipeline(&yaml);
    let (mut child, head, rest) = spawn_until_event(
        &[
            "run",
            file.path().to_str().unwrap(),
            "--record-bundle",
            bundle.to_str().unwrap(),
        ],
        &[("ORNO_TEST_LLM_TRANSPORT", "dummy")],
        "node_started",
        Duration::from_secs(10),
    );
    // The pid is written only once `greet` has finished and the shell runs.
    pid_file.wait_written(&mut child, Duration::from_secs(10));
    send_signal(&child, "-INT");
    let exit_status = wait_for_exit(&mut child, Duration::from_secs(10));
    let stdout = head + &rest.join().expect("stdout reader thread");

    assert_eq!(
        exit_status.code(),
        Some(130),
        "expected exit 130, got {exit_status:?}: stdout=\n{stdout}",
    );
    assert_complete_bundle(&bundle, &stdout);
}

#[test]
fn bundle_records_the_pipeline_loaded_at_startup() {
    // The node rewrites the pipeline file mid-run; the bundle must still
    // carry the original text.
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("p.yaml");
    let bundle = dir.path().join("out.bundle");
    let yaml = format!(
        "version: 1\nnodes:\n  - id: n\n    kind: shell\n    command: sh\n    args: [\"-c\", \"echo EDIT''ED >> {}\"]\n",
        path.display()
    );
    std::fs::write(&path, &yaml).expect("write pipeline");
    orno()
        .args([
            "run",
            path.to_str().unwrap(),
            "--record-bundle",
            bundle.to_str().unwrap(),
        ])
        .assert()
        .success();
    assert!(
        std::fs::read_to_string(&path).unwrap().contains("EDITED"),
        "node must have edited the file"
    );
    let recorded = std::fs::read_to_string(&bundle).expect("bundle");
    assert!(!recorded.contains("EDITED"), "bundle: {recorded}");
}

#[test]
fn flush_failure_after_successful_run_fails_the_command() {
    // A directory at the bundle path makes the post-run bundle write fail.
    let dir = tempfile::tempdir().expect("tempdir");
    let bundle_dir = dir.path().join("bundle");
    std::fs::create_dir(&bundle_dir).expect("mkdir");
    let assert = orno_with_dummy_transport()
        .args([
            "run",
            "../../examples/hello/pipeline.yaml",
            "--record-bundle",
            bundle_dir.to_str().unwrap(),
        ])
        .assert()
        .failure()
        .stderr(contains("writing bundle"));
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    assert!(stdout.contains(r#""type":"run_finished""#), "{stdout}");
}

const UNDECLARED_AGENT_PIPELINE: &str = r#"
version: 1
nodes:
  - id: side_effect
    kind: shell
    command: echo
    args: ["ran"]
  - id: ask
    kind: agent
    agent: ghost
    needs: [side_effect]
    initial_prompt: "hi"
"#;

#[test]
fn run_rejects_undeclared_agent_before_any_node_starts() {
    let file = write_pipeline(UNDECLARED_AGENT_PIPELINE);
    let assert = orno()
        .args(["run", file.path().to_str().unwrap()])
        .assert()
        .failure()
        .stderr(contains("undeclared agent `ghost`"));
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    assert!(
        !stdout.contains("node_started"),
        "no node may start when validation fails: {stdout}"
    );
}

#[test]
fn plan_rejects_undeclared_agent() {
    let file = write_pipeline(UNDECLARED_AGENT_PIPELINE);
    orno()
        .args(["plan", file.path().to_str().unwrap()])
        .assert()
        .failure()
        .stderr(contains("undeclared agent `ghost`"));
}

#[test]
fn run_rejects_template_syntax_error_before_any_node_starts() {
    let yaml = r#"
version: 1
nodes:
  - id: bad_template
    kind: shell
    command: "{{ invalid syntax ]}"
"#;
    let file = write_pipeline(yaml);
    let assert = orno()
        .args(["run", file.path().to_str().unwrap()])
        .assert()
        .failure()
        .stderr(contains("bad_template"));
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).unwrap();
    assert!(!stdout.contains("node_started"), "{stdout}");
}
