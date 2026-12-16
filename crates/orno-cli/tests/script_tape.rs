//! `orno run --record` / `--resume` and `orno replay` on JS pipelines.

use assert_cmd::Command;
use predicates::str::contains;
use serde_json::Value;

/// Provider key env vars stripped from every child, as in `script.rs`.
const PROVIDER_KEY_ENVS: [&str; 3] = ["OPENAI_API_KEY", "ANTHROPIC_API_KEY", "OPENROUTER_API_KEY"];

fn orno() -> Command {
    let mut cmd = Command::cargo_bin("orno").expect("orno binary should build");
    for name in PROVIDER_KEY_ENVS {
        cmd.env_remove(name);
    }
    // The script declares TOKEN, so every live run needs a value for it.
    cmd.env("TOKEN", "placeholder-token")
        .env_remove("ORNO_TEST_LLM_TRANSPORT");
    cmd
}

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

/// A script that asks one agent, then runs `tail` (a command call).
struct Fixture {
    dir: tempfile::TempDir,
}

impl Fixture {
    fn new(run_body: &str) -> Self {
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
    commands: {{
      echo: {{ argv: ["echo"] }},
      show: {{ argv: ["sh", "-c", "echo $TOKEN"], env: {{ TOKEN: secret("TOKEN") }} }},
    }},
  }};
}}
export async function run(ctx) {{ {run_body} }}
"#
        );
        Self::from_source(&source)
    }

    fn from_source(source: &str) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("pipeline.js"), source).expect("write script");
        Self { dir }
    }

    fn script(&self) -> String {
        self.dir.path().join("pipeline.js").display().to_string()
    }

    fn file(&self, name: &str) -> String {
        self.dir.path().join(name).display().to_string()
    }
}

const GREET_THEN_ECHO: &str = "const g = await ctx.agent.greeter(\"hello\");\n\
    const e = await ctx.cmd.echo([g.text]);\n\
    return { g: g.text, e: e.stdout.trim(), roll: Math.random(), id: ctx.run.id };";

/// The event stream with each envelope's timestamp dropped, one JSON value per line.
fn stream(stdout: &[u8]) -> Vec<Value> {
    String::from_utf8(stdout.to_vec())
        .expect("utf8")
        .lines()
        .map(|line| {
            let mut value: Value = serde_json::from_str(line).expect("one envelope per line");
            value.as_object_mut().expect("object").remove("timestamp");
            value
        })
        .collect()
}

fn recorded(fixture: &Fixture, name: &str) -> (Vec<Value>, String) {
    let path = fixture.file(name);
    let out = orno_with_dummy_transport()
        .args(["run", &fixture.script(), "--record", &path])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    (stream(&out), path)
}

#[cfg(unix)]
#[test]
fn private_cmd_omits_uncertain_stderr_before_settlement_and_replay() {
    const OMITTED: &str = "[output omitted: incomplete capture]";
    let source = r#"
export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 2, timeout_secs: 15 },
    middleware: { pii: POLICY },
    commands: { fixture: { argv: ["sh", "-c"] } },
  };
}
export async function run(ctx) {
  const prefix = "printf complete; exec 1>&-; printf partial >&2; ";
  const timed = await ctx.cmd.fixture([prefix + "exec sleep 30"], { timeout_secs: 1 });
  const exited = await ctx.cmd.fixture([prefix + "sleep 30 & exit 7"]);
  return [timed, exited];
}
"#;
    for (policy, expected_stderr) in [("{}", OMITTED), ("false", "partial")] {
        let fx = Fixture::from_source(&source.replace("POLICY", policy));
        let tape = fx.file("run.ndjson");
        let run = orno()
            .args(["run", &fx.script(), "--record", &tape])
            .assert()
            .success();
        let events = stream(&run.get_output().stdout);
        let output = &events.last().unwrap()["event"]["output"];
        for row in output.as_array().expect("command results") {
            assert_eq!(row["stdout"], "complete");
            assert_eq!(row["stderr"], expected_stderr);
        }
        assert_eq!(output[0]["timed_out"], true);
        assert_eq!(output[1]["exit_code"], 7);
        let failures: Vec<_> = events
            .iter()
            .map(|row| &row["event"])
            .filter(|event| event["type"] == "node_finished")
            .map(|event| &event["failure"]["stderr_tail"])
            .collect();
        assert_eq!(failures, [&expected_stderr, &expected_stderr]);
        let tape_contents = std::fs::read_to_string(&tape).unwrap();
        assert_eq!(tape_contents.contains("partial"), policy == "false");
        let replay = orno().args(["replay", &tape]).assert().success();
        assert_eq!(stream(&replay.get_output().stdout), events);
    }
}

#[cfg(unix)]
const HOST_IDENTITY_SCRIPT: &str = r#"
export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 2, timeout_secs: 15 },
    middleware: { pii: POLICY },
    commands: {
      fixture_canary: { argv: ["sh", "-c", "printf first >> effects.txt"] },
      another_canary: { argv: ["sh", "-c", "printf second >> effects.txt"] },
    },
  };
}
export async function run(ctx) {
  const result = [];
  for (const name of ["fixture_canary", "another_canary"]) {
    try { result.push((await ctx.cmd[name]([])).ok); }
    catch (err) { result.push(err.kind); }
  }
  return result;
}
"#;

#[cfg(unix)]
#[test]
fn private_host_call_blocks_declared_identity_before_dispatch_and_replays_refusal() {
    let privacy = r#"{ recognizers: [{ id: "fixture", kind: "regex", pattern: "^(fixture_canary|another_canary#1)$", action: "redact" }] }"#;
    for (policy, private) in [(privacy, true), ("false", false)] {
        let fx = Fixture::from_source(&HOST_IDENTITY_SCRIPT.replace("POLICY", policy));
        let tape = fx.file("run.ndjson");
        let run = orno()
            .current_dir(fx.dir.path())
            .env("RUST_LOG", "orno_core=debug")
            .args(["run", &fx.script(), "--record", &tape])
            .assert()
            .success();
        let events = stream(&run.get_output().stdout);
        let starts: Vec<_> = events
            .iter()
            .map(|row| &row["event"])
            .filter(|event| event["type"] == "node_started")
            .map(|event| event["node_id"].as_str().unwrap())
            .collect();
        let output = &events.last().unwrap()["event"]["output"];
        let log = String::from_utf8_lossy(&run.get_output().stderr);
        assert!(log.contains("host call starting"), "{log}");
        let effects = std::path::Path::new(&fx.file("effects.txt")).to_path_buf();
        if private {
            assert!(!effects.exists());
            assert_eq!(
                output,
                &serde_json::json!(["privacy_blocked", "privacy_blocked"])
            );
            assert_eq!(starts.len(), 2);
            assert_ne!(starts[0], starts[1]);
            for bytes in [&run.get_output().stdout, &run.get_output().stderr] {
                assert!(!String::from_utf8_lossy(bytes).contains("_canary"));
            }
            assert!(!std::fs::read_to_string(&tape).unwrap().contains("_canary"));
        } else {
            assert_eq!(std::fs::read_to_string(&effects).unwrap(), "firstsecond");
            assert_eq!(output, &serde_json::json!([true, true]));
            assert_eq!(starts, ["fixture_canary#1", "another_canary#1"]);
        }
        let replay = orno().args(["replay", &tape]).assert().success();
        assert_eq!(stream(&replay.get_output().stdout), events);
        assert_eq!(effects.exists(), !private);
    }
}

#[cfg(unix)]
#[test]
fn host_identity_checks_do_not_apply_unrelated_json_field_rules() {
    let fixture = Fixture::from_source(&HOST_IDENTITY_SCRIPT.replace(
        "POLICY",
        r#"{ fields: [{ id: "name", pointer: "/name", action: "redact" }] }"#,
    ));
    let result = orno()
        .current_dir(fixture.dir.path())
        .args(["run", &fixture.script()])
        .assert()
        .success();
    let events = stream(&result.get_output().stdout);
    assert_eq!(
        events.last().unwrap()["event"]["output"],
        serde_json::json!([true, true])
    );
    assert_eq!(
        std::fs::read_to_string(fixture.file("effects.txt")).unwrap(),
        "firstsecond"
    );
}

#[cfg(unix)]
#[test]
fn host_identity_refused_by_a_resolved_secret_replays_without_the_secret() {
    let fixture = Fixture::from_source(
        r#"
export const secrets = ["TOKEN"];
export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 15 },
    commands: { "placeholder-token": { argv: ["echo"] } },
  };
}
export async function run(ctx) {
  try { await ctx.cmd["placeholder-token"]([]); return "ran"; }
  catch (err) { return err.kind; }
}
"#,
    );
    let tape = fixture.file("run.ndjson");
    let record = orno()
        .args(["run", &fixture.script(), "--record", &tape])
        .assert()
        .success();
    let original = stream(&record.get_output().stdout);
    assert_eq!(
        original.last().unwrap()["event"]["output"],
        "privacy_blocked"
    );
    assert!(
        !std::fs::read_to_string(&tape)
            .unwrap()
            .contains("placeholder-token")
    );
    let replay = orno()
        .env_remove("TOKEN")
        .env("RUST_LOG", "orno_core=debug")
        .args(["replay", &tape])
        .assert()
        .success();
    assert_eq!(stream(&replay.get_output().stdout), original);
    assert!(!String::from_utf8_lossy(&replay.get_output().stderr).contains("placeholder-token"));
}

#[test]
fn configured_tape_from_previous_privacy_boundary_is_refused() {
    // Recorded with boundary_version 1 for this fixture's resolved policy.
    const V1_POLICY: &str = "2be8ada001652362cf42be5348761ab08c620342d16c947cce1d1f87476a89f4";
    let fixture = Fixture::from_source(
        r#"
export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 15 },
    middleware: { pii: {} },
    commands: { echo: { argv: ["echo"] } },
  };
}
export async function run(ctx) { return (await ctx.cmd.echo(["hello"])).stdout; }
"#,
    );
    let current = fixture.file("current.ndjson");
    orno()
        .args(["run", &fixture.script(), "--record", &current])
        .assert()
        .success();
    orno().args(["replay", &current]).assert().success();
    let recording = std::fs::read_to_string(&current).expect("read current tape");
    let (header, entries) = recording.split_once('\n').expect("split tape header");
    let mut header: Value = serde_json::from_str(header).expect("decode current header");
    header["policy_digest"] = Value::String(V1_POLICY.to_owned());
    let old = fixture.file("old-boundary.ndjson");
    let old_recording = format!("{header}\n{entries}");
    std::fs::write(&old, &old_recording).expect("write old boundary header");
    let destination = fixture.file("refused.ndjson");
    orno()
        .args(["replay", &old])
        .assert()
        .code(1)
        .stdout("")
        .stderr(contains("policy"));
    orno()
        .args([
            "run",
            &fixture.script(),
            "--resume",
            &old,
            "--record",
            &destination,
        ])
        .assert()
        .code(1)
        .stdout("")
        .stderr(contains("policy"));
    assert_eq!(std::fs::read_to_string(&old).unwrap(), old_recording);
    assert!(!std::path::Path::new(&destination).exists());
}

#[test]
fn replay_reproduces_the_stream_without_a_model_or_a_process() {
    let fixture = Fixture::new(GREET_THEN_ECHO);
    let (original, rec) = recorded(&fixture, "run.ndjson");

    // No fake transport, no keys: the recording is the only source.
    let out = orno()
        .args(["replay", &rec])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();

    assert_eq!(stream(&out), original);
}

const MULTI_TURN_EXAMPLE: &str = "../../examples/multi-turn/pipeline.js";
const HISTORY_OPTION: &str = ", { history: first.transcript }";

/// Records `script` into `dir/run.ndjson` while the scripted model answers
/// "first reply", then "second reply"; returns the event stream and the tape path.
fn record_multi_turn(script: &str, dir: &std::path::Path) -> (Vec<Value>, String) {
    let replies = dir.join("replies.json");
    let tape = serde_json::json!([
        { "content": "first reply", "finish_reason": "stop" },
        { "content": "second reply", "finish_reason": "stop" },
    ]);
    std::fs::write(&replies, tape.to_string()).expect("write scripted replies");
    let recording = dir.join("run.ndjson").display().to_string();
    let out = orno()
        .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", &replies)
        .args(["run", script, "--record", &recording])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    (stream(&out), recording)
}

/// The two `call` entries of a recording, in tape order.
fn two_recorded_calls(recording: &str) -> [Value; 2] {
    let calls: Vec<Value> = std::fs::read_to_string(recording)
        .expect("read recording")
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("one tape entry per line"))
        .filter(|entry| entry["type"] == "call")
        .collect();
    calls
        .try_into()
        .unwrap_or_else(|calls: Vec<Value>| panic!("expected two recorded calls: {calls:?}"))
}

#[test]
fn multi_turn_example_records_and_replays() {
    require_test_transport();
    let dir = tempfile::tempdir().expect("tempdir");
    let (original, recording) = record_multi_turn(MULTI_TURN_EXAMPLE, dir.path());
    let agent_calls: Vec<&Value> = original
        .iter()
        .map(|envelope| &envelope["event"])
        .filter(|event| event["type"] == "node_finished" && event["node_kind"] == "agent")
        .collect();
    assert_eq!(agent_calls.len(), 2, "{agent_calls:?}");
    assert!(
        agent_calls.iter().all(|event| event["ok"] == true),
        "{agent_calls:?}"
    );
    let end = &original.last().expect("events")["event"];
    assert_eq!(end["type"], "run_finished");
    assert_eq!(end["ok"], true, "{end}");
    assert_eq!(
        end["output"],
        serde_json::json!({ "first": "first reply", "answer": "second reply" })
    );

    let [first, _] = two_recorded_calls(&recording);
    let transcript = first["result"]["resolved"]["transcript"]
        .as_array()
        .unwrap_or_else(|| panic!("call #1 settled without a transcript: {first}"));
    let roles: Vec<&str> = transcript
        .iter()
        .map(|message| message["role"].as_str().unwrap_or_default())
        .collect();
    assert_eq!(roles, ["user", "assistant"], "{transcript:?}");
    let prompt = transcript[0]["content"].as_str().unwrap_or_default();
    assert!(!prompt.is_empty(), "{transcript:?}");
    assert_eq!(
        transcript[0],
        serde_json::json!({ "role": "user", "content": prompt })
    );
    assert_eq!(
        transcript[1],
        serde_json::json!({ "role": "assistant", "content": "first reply" })
    );

    // No fake transport: the second call, history included, comes from the recording.
    let out = orno()
        .args(["replay", &recording])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    assert_eq!(stream(&out), original);
}

#[test]
fn multi_turn_example_history_changes_the_second_request_hash() {
    require_test_transport();
    let dir = tempfile::tempdir().expect("tempdir");
    let (_, recording) = record_multi_turn(MULTI_TURN_EXAMPLE, dir.path());
    let [first, second] = two_recorded_calls(&recording);
    let source = std::fs::read_to_string(MULTI_TURN_EXAMPLE).expect("read the multi-turn example");
    assert!(
        source.contains(HISTORY_OPTION),
        "the example's second call no longer passes `{HISTORY_OPTION}`"
    );
    let calls_with = |history_option: &str| {
        let fixture = Fixture::from_source(&source.replace(HISTORY_OPTION, history_option));
        let (_, recording) = record_multi_turn(&fixture.script(), fixture.dir.path());
        two_recorded_calls(&recording)
    };

    // The scripted transport ignores requests, so compare request hashes with and
    // without the option to prove history reaches call #2.
    let [first_alone, second_alone] = calls_with("");
    assert_eq!(
        first_alone["request_hash"], first["request_hash"],
        "call #1 must not depend on history"
    );
    assert_eq!(second_alone["node_id"], second["node_id"]);
    assert_ne!(
        second_alone["request_hash"], second["request_hash"],
        "call #2 must carry the history"
    );

    // Call #1's recorded transcript, passed as a literal, hashes the same: the
    // example sends exactly that transcript, in order.
    let transcript = &first["result"]["resolved"]["transcript"];
    let [_, second_literal] = calls_with(&format!(", {{ history: {transcript} }}"));
    assert_eq!(
        second_literal["request_hash"], second["request_hash"],
        "call #2 must send call #1's transcript as its history"
    );
}

#[test]
fn a_moved_recording_and_script_still_replay() {
    let fixture = Fixture::new(GREET_THEN_ECHO);
    let (original, rec) = recorded(&fixture, "run.ndjson");
    let header: Value = serde_json::from_str(
        std::fs::read_to_string(&rec)
            .expect("read")
            .lines()
            .next()
            .expect("header line"),
    )
    .expect("json header");
    // Relative to the recording, so no machine-specific prefix lands in it.
    assert_eq!(header["script"]["path"], "pipeline.js");

    let moved = tempfile::tempdir().expect("tempdir");
    for name in ["pipeline.js", "run.ndjson"] {
        std::fs::copy(fixture.file(name), moved.path().join(name)).expect("copy");
    }
    drop(fixture);

    let out = orno()
        .current_dir(std::env::temp_dir())
        .arg("replay")
        .arg(moved.path().join("run.ndjson"))
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    assert_eq!(stream(&out), original);
}

#[test]
fn replay_with_a_changed_script_is_refused() {
    let fixture = Fixture::new(GREET_THEN_ECHO);
    let (_, rec) = recorded(&fixture, "run.ndjson");
    let edited = std::fs::read_to_string(fixture.script())
        .expect("read")
        .replace("\"hello\"", "\"goodbye\"");
    std::fs::write(fixture.script(), edited).expect("write");

    orno()
        .args(["replay", &rec])
        .assert()
        .code(1)
        .stdout("")
        .stderr(contains("changed since it was recorded"));
}

#[test]
fn replay_of_a_truncated_recording_fails_at_the_missing_call() {
    let fixture = Fixture::new(GREET_THEN_ECHO);
    let (_, rec) = recorded(&fixture, "run.ndjson");
    let cut = fixture.file("cut.ndjson");
    let lines: Vec<String> = std::fs::read_to_string(&rec)
        .expect("read")
        .lines()
        .take(2)
        .map(str::to_string)
        .collect();
    std::fs::write(&cut, lines.join("\n") + "\n").expect("write");

    let out = orno()
        .args(["replay", &cut])
        .assert()
        .code(1)
        .stderr(contains("replay cannot answer call `echo#1`"))
        .get_output()
        .stdout
        .clone();

    let events = stream(&out);
    let end = &events.last().expect("events")["event"];
    assert_eq!(end["type"], "run_finished");
    assert_eq!(end["error"]["kind"], "replay_miss");
}

#[test]
fn resume_continues_a_killed_run_with_the_same_id_and_no_new_model_call() {
    let fixture = Fixture::new(GREET_THEN_ECHO);
    let (original, rec) = recorded(&fixture, "full.ndjson");
    // What a kill after the agent call leaves: the header and one call.
    let cut = fixture.file("cut.ndjson");
    let lines: Vec<String> = std::fs::read_to_string(&rec)
        .expect("read")
        .lines()
        .take(2)
        .map(str::to_string)
        .collect();
    std::fs::write(&cut, lines.join("\n") + "\n").expect("write");
    // A transport with no answers left: a live agent call would fail the run.
    let empty = fixture.file("empty-tape.json");
    std::fs::write(&empty, "[]").expect("write");
    let resumed_rec = fixture.file("resumed.ndjson");

    let out = orno()
        .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", &empty)
        .args([
            "run",
            &fixture.script(),
            "--resume",
            &cut,
            "--record",
            &resumed_rec,
        ])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();

    assert_eq!(
        stream(&out),
        original,
        "same run id, same events, same output"
    );
    let calls = std::fs::read_to_string(&resumed_rec)
        .expect("read")
        .lines()
        .filter(|l| l.contains("\"type\":\"call\""))
        .count();
    assert_eq!(calls, 2, "the replayed prefix and the live tail");
}

#[test]
fn resume_skips_an_unreferenced_mcp_server() {
    let fixture = Fixture::from_source(
        r#"
export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 2, timeout_secs: 60 },
    mcp_servers: { idle: { transport: "stdio", command: ["/nonexistent-mcp-server-xyz-12345"] } },
    commands: { echo: { argv: ["echo"] } },
  };
}
export async function run(ctx) { return (await ctx.cmd.echo(["hi"])).stdout.trim(); }
"#,
    );
    let (original, rec) = recorded(&fixture, "run.ndjson");

    let out = orno()
        .args(["run", &fixture.script(), "--resume", &rec])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();

    assert_eq!(stream(&out), original);
    assert!(
        original.iter().all(|e| e["event"]["server"] != "idle"),
        "{original:?}"
    );
}

#[test]
fn a_changed_prompt_runs_live_on_resume() {
    let fixture = Fixture::new(GREET_THEN_ECHO);
    let (_, rec) = recorded(&fixture, "run.ndjson");
    let edited = std::fs::read_to_string(fixture.script())
        .expect("read")
        .replace("\"hello\"", "\"goodbye\"");
    std::fs::write(fixture.script(), edited).expect("write");

    let out = orno_with_dummy_transport()
        .args(["run", &fixture.script(), "--resume", &rec])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();

    let text = String::from_utf8(out).expect("utf8");
    assert!(text.contains("[dummy]"), "the edited call ran: {text}");
    assert!(text.contains("goodbye"), "{text}");
}

#[test]
fn a_recording_holds_no_secret_value() {
    let secret = "hunter2-hunter2";
    let fixture = Fixture::new(
        "const r = await ctx.cmd.show(); await ctx.agent.greeter(`go ${r.stdout}`); return r.stdout;",
    );
    let rec = fixture.file("run.ndjson");

    orno_with_dummy_transport()
        .env("TOKEN", secret)
        .args(["run", &fixture.script(), "--record", &rec])
        .assert()
        .success();

    let text = std::fs::read_to_string(&rec).expect("read recording");
    assert!(!text.contains(secret), "{text}");
    assert!(text.contains("***"), "{text}");
}

#[test]
fn record_refuses_an_existing_file() {
    let fixture = Fixture::new(GREET_THEN_ECHO);
    let (_, rec) = recorded(&fixture, "run.ndjson");

    orno_with_dummy_transport()
        .args(["run", &fixture.script(), "--record", &rec])
        .assert()
        .failure()
        .stdout("")
        .stderr(contains("creating recording"));
}

#[cfg(unix)]
mod privacy {
    use std::fs;
    use std::path::Path;
    use std::process::Output;

    use assert_cmd::Command;
    use predicates::prelude::PredicateBooleanExt;
    use predicates::str::contains;
    use serde_json::{Value, json};

    use super::{
        Fixture, orno, orno_with_dummy_transport, recorded, require_test_transport, stream,
    };

    const EMAIL: &str = "tape-admission@example.test";
    const ADMISSIBLE: &str = "public-branch";
    const FIELD_CANARY: &str = "tape-structured-field";
    const STARTS: &str = "starts.txt";
    const EFFECTS: &str = "effects.txt";

    const MCP_SERVER: &str = r#"
import json, sys

with open(sys.argv[1], "a") as counter:
    counter.write("started\n")

for line in sys.stdin:
    message = json.loads(line)
    method = message.get("method")
    if method == "initialize":
        result = {"protocolVersion": "2024-11-05", "capabilities": {},
                  "serverInfo": {"name": "tape-probe", "version": "1"}}
    elif method == "tools/list":
        result = {"tools": []}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": message["id"], "result": result}), flush=True)
"#;

    const ENV_PIPELINE: &str = r#"
import { marker, probe, server } from "./host.js";
import { inherited } from "./policy.js";

export const env = ["CONTACT"];
export const secrets = ["TOKEN"];

export function plan(ctx) {
  const contact = ctx.env.CONTACT;
  const email = contact === "tape-admission@example.test";
  const configured = email || contact === "public-branch" || contact === "tape-structured-field";
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 30 },
    middleware: configured ? inherited : {},
    agents: { probe },
    mcp_servers: { tape_probe: server },
    commands: { mark: { argv: [...marker, email ? "email-plan" : "other-plan"] } },
  };
}

export async function run(ctx) {
  const branch = ctx.env.CONTACT === "tape-admission@example.test" ? "email-run" : "other-run";
  const result = await ctx.cmd.mark([branch]);
  return result.stdout.trim();
}
"#;

    const POLICY_PIPELINE: &str = r#"
import { secret } from "orno";
import { marker, probe, server } from "./host.js";
import { inherited, child } from "./policy.js";
import { tail } from "./payload.js";

export const secrets = ["TOKEN"];

function agent(depth, allowed_tools, middleware = {}) {
  return {
    model: "m", provider: "openai", allowed_tools, middleware,
    price: { input_usd_per_mtok: 100000, output_usd_per_mtok: 200000 },
    policy: { max_iterations: 1, max_total_tokens: 1000, max_tool_calls: depth,
      max_subagent_depth: depth, allow_mutations: false, allow_network: false,
      max_parse_retries: 0 },
  };
}

export function plan() {
  return {
    budget: { max_agent_calls: 2, max_cmd_calls: 1, max_cost_usd: 3, timeout_secs: 30 },
    agents: {
      parent: agent(2, ["subagent.relay"]),
      relay: agent(1, ["subagent.child"]),
      child: agent(0, [], child),
      probe,
    },
    middleware: inherited,
    mcp_servers: { tape_probe: server },
    commands: { mark: { argv: marker, env: { TOKEN: secret("TOKEN") } } },
  };
}

export async function run(ctx) {
  const first = await ctx.agent.parent("first greeting");
  const second = await ctx.agent.parent("second greeting");
  const result = await ctx.cmd.mark([tail]);
  return { first: first.text, second: second.text, tail: result.stdout.trim() };
}
"#;

    fn mcp_fixture(source: &str) -> Fixture {
        let fixture = Fixture::from_source(source);
        fs::write(fixture.file("server.py"), MCP_SERVER).expect("write MCP fixture");
        let server = json!({
            "transport": "stdio",
            "command": ["python3", fixture.file("server.py"), fixture.file(STARTS)],
        });
        let marker = json!([
            "sh",
            "-c",
            "printf '%s\\n' \"$@\" >> \"$0\"; printf '%s\\n' \"$@\"",
            fixture.file(EFFECTS),
        ]);
        // An agent that lists the server's tools, so `orno run` starts it.
        let probe = json!({
            "model": "m", "provider": "openai", "allowed_tools": ["mcp.tape_probe.*"],
            "price": { "input_usd_per_mtok": 1, "output_usd_per_mtok": 1 },
            "policy": { "max_iterations": 1, "max_total_tokens": 1000, "max_tool_calls": 1,
                "max_subagent_depth": 0, "allow_mutations": true, "allow_network": true,
                "max_parse_retries": 0 },
        });
        fs::write(
            fixture.file("host.js"),
            format!(
                "export const server = {server};\nexport const marker = {marker};\n\
                 export const probe = {probe};\n"
            ),
        )
        .expect("write host fixture declarations");
        fixture
    }

    fn email_policy(action: Option<&str>) -> Value {
        action.map_or_else(
            || json!({}),
            |action| {
                json!({"pii": {"recognizers": [{"kind": "email", "id": "email", "action": action}]}})
            },
        )
    }

    fn write_policy(fixture: &Fixture, inherited: &Value, child: &Value) {
        fs::write(
            fixture.file("policy.js"),
            format!("export const inherited = {inherited};\nexport const child = {child};\n"),
        )
        .expect("write policy module");
    }

    fn policy_fixture(inherited: Option<&str>, child: Option<&str>) -> Fixture {
        let fixture = mcp_fixture(POLICY_PIPELINE);
        write_policy(&fixture, &email_policy(inherited), &email_policy(child));
        fs::write(
            fixture.file("payload.js"),
            "export const tail = 'recorded-tail';",
        )
        .expect("write initial payload");
        fixture
    }

    fn clear_counters(fixture: &Fixture) {
        for counter in [STARTS, EFFECTS] {
            fs::write(fixture.file(counter), "").expect("clear fixture counter");
        }
    }

    fn assert_counters(fixture: &Fixture, starts: &str, effects: &str) {
        assert_eq!(
            fs::read_to_string(fixture.file(STARTS)).expect("startup counter"),
            starts
        );
        assert_eq!(
            fs::read_to_string(fixture.file(EFFECTS)).expect("command effects"),
            effects
        );
    }

    fn run_finished(events: &[Value]) -> &Value {
        events
            .iter()
            .map(|envelope| &envelope["event"])
            .find(|event| event["type"] == "run_finished")
            .expect("run finished event")
    }

    fn assert_env_refused(command: &mut Command, raw_value: &str) {
        command.assert().code(1).stdout("").stderr(
            contains("declared environment")
                .and(contains("recording"))
                .and(contains(raw_value).not()),
        );
    }

    #[test]
    fn ordinary_run_branches_on_original_declared_env_in_plan_and_run() {
        let fixture = mcp_fixture(ENV_PIPELINE);
        write_policy(&fixture, &email_policy(Some("block")), &json!({}));
        let out = orno()
            .env("CONTACT", EMAIL)
            .args(["run", &fixture.script()])
            .assert()
            .success();
        let events = stream(&out.get_output().stdout);
        assert_eq!(run_finished(&events)["output"], "email-plan\nemail-run");
        assert_counters(&fixture, "started\n", "email-plan\nemail-run\n");
    }

    #[test]
    fn recording_refuses_blocked_or_masked_env_before_creating_a_tape_or_starting_effects() {
        const SECRET: &str = "tape-fixture-secret-canary";
        let field_policy = json!({
            "pii": {"fields": [{"id": "contact", "pointer": "/env/CONTACT", "action": "redact"}]},
        });
        for (policy, value) in [
            (email_policy(Some("block")), EMAIL),
            (email_policy(Some("redact")), EMAIL),
            (field_policy, FIELD_CANARY),
            (json!({}), SECRET),
        ] {
            let fixture = mcp_fixture(ENV_PIPELINE);
            write_policy(&fixture, &policy, &json!({}));
            clear_counters(&fixture);
            let tape = fixture.file("unsafe.ndjson");
            assert_env_refused(
                orno().env("CONTACT", value).env("TOKEN", SECRET).args([
                    "run",
                    &fixture.script(),
                    "--record",
                    &tape,
                ]),
                value,
            );
            assert_counters(&fixture, "", "");
            assert!(!Path::new(&tape).exists(), "refusal created a tape");
        }
    }

    #[test]
    fn resume_refuses_unsafe_env_without_starting_effects_or_changing_tapes() {
        let fixture = mcp_fixture(ENV_PIPELINE);
        write_policy(&fixture, &email_policy(Some("redact")), &json!({}));
        let seed = fixture.file("admissible.ndjson");
        let destination = fixture.file("unsafe.ndjson");
        orno()
            .env("CONTACT", ADMISSIBLE)
            .args(["run", &fixture.script(), "--record", &seed])
            .assert()
            .success();
        assert_counters(&fixture, "started\n", "other-plan\nother-run\n");
        let admitted = fs::read(&seed).expect("read original tape");
        let lines = tape_lines(&admitted);
        assert_eq!(lines[0]["env"]["CONTACT"], ADMISSIBLE);
        clear_counters(&fixture);

        assert_env_refused(
            orno()
                .env("CONTACT", EMAIL)
                .args(["run", &fixture.script(), "--resume", &seed]),
            EMAIL,
        );
        assert_env_refused(
            orno().env("CONTACT", EMAIL).args([
                "run",
                &fixture.script(),
                "--resume",
                &seed,
                "--record",
                &destination,
            ]),
            EMAIL,
        );
        assert_counters(&fixture, "", "");
        assert_eq!(fs::read(&seed).expect("read resume tape"), admitted);
        assert!(!Path::new(&destination).exists(), "refusal created a tape");
    }

    fn tape_lines(bytes: &[u8]) -> Vec<Value> {
        std::str::from_utf8(bytes)
            .expect("UTF-8 tape")
            .lines()
            .map(|line| serde_json::from_str(line).expect("one tape entry per line"))
            .collect()
    }

    fn assert_mcp_tape_phases(entries: &[Value]) {
        let phases: Vec<_> = entries
            .iter()
            .filter(|line| line["type"] == "run_event" && line["event"]["server"] == "tape_probe")
            .map(|line| {
                (
                    line["phase"].as_str().expect("tape phase"),
                    line["event"]["type"].as_str().expect("MCP event type"),
                )
            })
            .collect();
        assert_eq!(
            phases,
            [
                ("before", "mcp_server_starting"),
                ("before", "mcp_server_handshaked"),
                ("after", "mcp_server_shutting_down"),
                ("after", "mcp_server_exited"),
            ]
        );
    }

    fn assert_mcp_lifecycle(events: &[Value]) {
        let types: Vec<_> = events
            .iter()
            .map(|line| line["event"]["type"].as_str().expect("event type"))
            .collect();
        assert!(
            types.starts_with(&[
                "mcp_server_starting",
                "mcp_server_handshaked",
                "run_started"
            ]),
            "{types:?}"
        );
        assert!(
            types.ends_with(&[
                "run_finished",
                "mcp_server_shutting_down",
                "mcp_server_exited"
            ]),
            "{types:?}"
        );
    }

    fn assert_identity_refused(output: &Output) {
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(
            output.stdout.is_empty(),
            "preflight emitted an event: {output:?}"
        );
        let stderr = std::str::from_utf8(&output.stderr).expect("UTF-8 stderr");
        assert!(
            stderr.contains("recording") && stderr.contains("policy"),
            "{stderr}"
        );
    }

    fn assert_policy_change_refused(
        fixture: &Fixture,
        tape: &str,
        inherited: Option<&str>,
        child: Option<&str>,
    ) {
        let entry = fs::read(fixture.script()).expect("read entry script");
        let original = fs::read(tape).expect("read recording");
        assert_mcp_tape_phases(&tape_lines(&original));
        assert_counters(fixture, "started\n", "recorded-tail\n");
        write_policy(fixture, &email_policy(inherited), &email_policy(child));
        assert_eq!(
            fs::read(fixture.script()).expect("read entry script"),
            entry
        );
        clear_counters(fixture);
        let destination = fixture.file("refused.ndjson");

        let replay = orno()
            .args(["replay", tape])
            .output()
            .expect("strict replay");
        let resume = orno_with_dummy_transport()
            .args([
                "run",
                &fixture.script(),
                "--resume",
                tape,
                "--record",
                &destination,
            ])
            .output()
            .expect("resume");
        assert_identity_refused(&replay);
        assert_identity_refused(&resume);
        assert_counters(fixture, "", "");
        assert_eq!(fs::read(tape).expect("read resume tape"), original);
        assert!(!Path::new(&destination).exists(), "refusal created a tape");
    }

    #[test]
    fn imported_inherited_policy_change_refuses_strict_replay_and_resume() {
        let fixture = policy_fixture(Some("redact"), None);
        let (_, tape) = recorded(&fixture, "run.ndjson");
        assert_policy_change_refused(&fixture, &tape, Some("block"), None);
    }

    #[test]
    fn imported_transitive_child_policy_change_refuses_strict_replay_and_resume() {
        let fixture = policy_fixture(Some("redact"), Some("redact"));
        let (_, tape) = recorded(&fixture, "run.ndjson");
        assert_policy_change_refused(&fixture, &tape, Some("redact"), Some("block"));
    }

    fn legacy_tape(fixture: &Fixture, tape: &str) -> String {
        let raw = fs::read_to_string(tape).expect("read recording");
        let (header, entries) = raw.split_once('\n').expect("tape lines");
        let header: Value = serde_json::from_str(header).expect("header");
        let legacy_header = json!({
            "type": header["type"], "format_version": header["format_version"],
            "script": header["script"], "run_id": header["run_id"],
            "clock_ms": header["clock_ms"], "env": header["env"],
        });
        let legacy = fixture.file("legacy.ndjson");
        fs::write(&legacy, format!("{legacy_header}\n{entries}")).expect("write legacy tape");
        legacy
    }

    fn scripted(fixture: &Fixture, replies: &Value) -> Command {
        require_test_transport();
        let path = fixture.file("responses.json");
        fs::write(&path, replies.to_string()).expect("write scripted replies");
        let mut command = orno();
        command
            .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
            .env("ORNO_TEST_SCRIPTED_TAPE", path);
        command
    }

    #[test]
    fn legacy_header_replays_and_resumes_with_all_policies_off() {
        let fixture = policy_fixture(None, None);
        let (original, tape) = recorded(&fixture, "run.ndjson");
        let legacy = legacy_tape(&fixture, &tape);
        let entries = tape_lines(&fs::read(&tape).expect("read recording"));
        assert!(entries[0].get("policy_digest").is_none());
        clear_counters(&fixture);

        let replay = orno().args(["replay", &legacy]).assert().success();
        assert_eq!(stream(&replay.get_output().stdout), original);
        assert_counters(&fixture, "", "");

        let resume = scripted(&fixture, &json!([]))
            .args(["run", &fixture.script(), "--resume", &legacy])
            .assert()
            .success();
        assert_eq!(stream(&resume.get_output().stdout), original);
        assert_counters(&fixture, "started\n", "");
    }

    #[test]
    fn legacy_header_refuses_a_configured_policy() {
        let fixture = policy_fixture(None, None);
        let (_, tape) = recorded(&fixture, "run.ndjson");
        let legacy = legacy_tape(&fixture, &tape);
        assert_policy_change_refused(&fixture, &legacy, Some("redact"), None);
    }

    #[test]
    fn configured_header_refuses_an_all_off_policy() {
        let fixture = policy_fixture(Some("redact"), None);
        let (_, tape) = recorded(&fixture, "run.ndjson");
        assert_policy_change_refused(&fixture, &tape, None, None);
    }

    #[test]
    fn matching_policy_resume_reuses_hits_and_runs_an_ordinary_miss_live() {
        let fixture = policy_fixture(Some("redact"), None);
        let (original, tape) = recorded(&fixture, "run.ndjson");
        let original_tape = fs::read(&tape).expect("read recording");
        let original_entries = tape_lines(&original_tape);
        let digest = original_entries[0]["policy_digest"]
            .as_str()
            .expect("configured policy digest");
        assert!(!digest.is_empty());
        let run_id = original_entries[0]["run_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .expect("recorded run ID");
        assert_eq!(run_finished(&original)["run_id"].as_str(), Some(run_id));

        fs::write(
            fixture.file("policy.js"),
            r#"
export const child = {};
export const inherited = {pii: {fields: [], recognizers: [{action: "redact", kind: "email", id: "email"}]}};
"#,
        )
        .expect("rewrite equivalent policy declarations");
        fs::write(
            fixture.file("payload.js"),
            "export const tail = 'live-tail';",
        )
        .expect("change only the tail request");
        clear_counters(&fixture);

        let strict = orno().args(["replay", &tape]).assert().code(1);
        let strict_events = stream(&strict.get_output().stdout);
        assert_eq!(run_finished(&strict_events)["error"]["kind"], "replay_miss");
        assert_eq!(run_finished(&strict_events)["error"]["node_id"], "mark#1");
        assert_counters(&fixture, "", "");

        let destination = fixture.file("resumed.ndjson");
        let resumed = scripted(&fixture, &json!([]))
            .env("TOKEN", "changed-fixture-token")
            .args([
                "run",
                &fixture.script(),
                "--resume",
                &tape,
                "--record",
                &destination,
            ])
            .assert()
            .success();
        let resumed_events = stream(&resumed.get_output().stdout);
        let resumed_output = &run_finished(&resumed_events)["output"];
        let recorded_output = &run_finished(&original)["output"];
        assert_eq!(resumed_output["first"], recorded_output["first"]);
        assert_eq!(resumed_output["second"], recorded_output["second"]);
        assert_eq!(resumed_output["tail"], "live-tail");
        assert_eq!(
            run_finished(&resumed_events)["run_id"].as_str(),
            Some(run_id)
        );
        assert_counters(&fixture, "started\n", "live-tail\n");
        let resumed_tape = tape_lines(&fs::read(&destination).expect("read resumed recording"));
        assert_eq!(resumed_tape[0]["policy_digest"], digest);
        assert_eq!(resumed_tape[0]["run_id"].as_str(), Some(run_id));
        assert_eq!(fs::read(&tape).expect("read resume tape"), original_tape);
    }

    fn read_validated_budget_tape(tape: &str) -> (String, usize, Value) {
        let raw = fs::read_to_string(tape).expect("read budget recording");
        let entries = tape_lines(raw.as_bytes());
        assert_mcp_tape_phases(&entries);
        let (index, call) = entries
            .into_iter()
            .enumerate()
            .find(|(_, line)| line["type"] == "call" && line["node_id"] == "parent#1")
            .expect("recorded first agent call");
        assert_eq!(
            call["usage"],
            json!({"total_tokens": 7, "input_tokens": 4, "output_tokens": 3, "cost_usd": 1.0})
        );
        (raw, index, call)
    }

    fn write_first_call_over_budget(raw: &str, index: usize, mut call: Value, path: &str) {
        // Event and JS result costs still say $1. Only CallUsage now exceeds the $3 run budget.
        call["usage"]["cost_usd"] = json!(4.0);
        let amended_line = call.to_string();
        let mut lines: Vec<_> = raw.lines().collect();
        lines[index] = &amended_line;
        fs::write(path, lines.join("\n") + "\n").expect("write changed usage tape");
    }

    #[test]
    fn configured_offline_replay_reemits_events_and_charges_recorded_spend() {
        let fixture = policy_fixture(Some("redact"), None);
        let tape = fixture.file("budget.ndjson");
        let scripted_response = json!({
            "content": "a fixture reply", "finish_reason": "stop",
            "usage": {"prompt_tokens": 4, "completion_tokens": 3, "total_tokens": 7},
        });
        let live = scripted(&fixture, &json!([scripted_response, scripted_response]))
            .args(["run", &fixture.script(), "--record", &tape])
            .assert()
            .success();
        let original = stream(&live.get_output().stdout);
        assert_mcp_lifecycle(&original);
        assert_counters(&fixture, "started\n", "recorded-tail\n");
        let (raw, first_agent, call) = read_validated_budget_tape(&tape);
        clear_counters(&fixture);

        let replay = orno()
            .env_remove("TOKEN")
            .args(["replay", &tape])
            .assert()
            .success();
        let replayed = stream(&replay.get_output().stdout);
        assert_mcp_lifecycle(&replayed);
        assert_eq!(replayed, original);
        assert_counters(&fixture, "", "");

        let amended_tape = fixture.file("amended-budget.ndjson");
        write_first_call_over_budget(&raw, first_agent, call, &amended_tape);
        let amended = orno()
            .env_remove("TOKEN")
            .args(["replay", &amended_tape])
            .assert()
            .code(1);
        let charged = stream(&amended.get_output().stdout);
        assert_mcp_lifecycle(&charged);
        let end = run_finished(&charged);
        assert_eq!(end["error"]["kind"], "budget_exceeded");
        assert_eq!(end["error"]["budget_kind"], "cost");
        let node_starts: Vec<_> = charged
            .iter()
            .map(|envelope| &envelope["event"])
            .filter(|event| event["type"] == "node_started")
            .map(|event| event["node_id"].as_str().expect("node ID"))
            .collect();
        assert_eq!(node_starts, ["parent#1"]);
        let first_finished = original
            .iter()
            .map(|envelope| &envelope["event"])
            .position(|event| event["type"] == "node_finished" && event["node_id"] == "parent#1")
            .expect("first agent finished");
        assert_eq!(charged[..=first_finished], original[..=first_finished]);
        assert_counters(&fixture, "", "");
    }
}

#[cfg(unix)]
#[test]
fn a_finished_regular_recording_has_order_and_replays_its_typed_failure() {
    let fixture = Fixture::new("return (await ctx.cmd.show()).exit_code;");
    let script = fixture.script();
    let source = std::fs::read_to_string(&script).expect("fixture source");
    std::fs::write(
        &script,
        source.replace("echo $TOKEN", "printf 'fixture failure' >&2; exit 3"),
    )
    .expect("write a command with a bounded failure");
    let tape = fixture.file("ordered.ndjson");
    let run = orno()
        .args(["run", &script, "--record", &tape])
        .assert()
        .success();
    let original = stream(&run.get_output().stdout);
    assert_eq!(original.last().expect("run end")["event"]["output"], 3);

    let lines: Vec<Value> = std::fs::read_to_string(&tape)
        .expect("finished tape")
        .lines()
        .map(|line| serde_json::from_str(line).expect("tape line"))
        .collect();
    let [header, call] = lines.as_slice() else {
        panic!("expected the header and one call: {lines:?}");
    };
    assert!(header.get("policy_digest").is_none());
    assert_eq!(call["order"], serde_json::json!([0, 1]));
    assert_eq!(
        call["failure"],
        serde_json::json!({
            "kind": "node_payload_failure", "exit_code": 3, "signal": null,
            "stderr_tail": "fixture failure",
        })
    );
    let replay = orno().args(["replay", &tape]).assert().success();
    assert_eq!(stream(&replay.get_output().stdout), original);
}

#[cfg(unix)]
#[test]
fn resumed_recording_uses_the_entry_bytes_loaded_before_the_tape_opened() {
    use std::io::Write;
    use std::path::Path;
    use std::time::Duration;

    use orno_core::execution::{OnMiss, ReplayTape, digest_of};
    use orno_core::script::{ScriptLimits, ScriptVm};

    let fixture = Fixture::new("return (await ctx.cmd.echo(['loaded entry'])).stdout.trim();");
    let script = fixture.script();
    let initial_tape = fixture.file("initial.ndjson");
    orno()
        .args(["run", &script, "--record", &initial_tape])
        .assert()
        .success();
    let initial = std::fs::read(&initial_tape).expect("resume fixture");
    let loaded = ScriptVm::load(Path::new(&script), &ScriptLimits::default())
        .expect("load the known fixture source");
    let fifo = fixture.file("gated-resume.ndjson");
    assert!(
        std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .expect("create resume gate")
            .success()
    );

    let writer = std::thread::spawn({
        let fifo = fifo.clone();
        let script = script.clone();
        move || {
            // The CLI opens the resume tape only after loading the entry VM.
            let mut pipe = wait_for_resume_fifo_reader(&fifo);
            std::fs::write(&script, b"export function run() { return 'replacement'; }")
                .expect("replace evaluated entry bytes");
            pipe.write_all(&initial).expect("release the resume gate");
        }
    });
    let tape = fixture.file("resumed.ndjson");
    let resumed = orno()
        .timeout(Duration::from_secs(10))
        .args(["run", &script, "--resume", &fifo, "--record", &tape])
        .assert()
        .success();
    writer.join().expect("resume gate writer");
    assert_eq!(
        stream(&resumed.get_output().stdout)
            .last()
            .expect("run end")["event"]["output"],
        "loaded entry"
    );

    let resumed = ReplayTape::load(Path::new(&tape), OnMiss::Fail).expect("finished resumed tape");
    assert_eq!(resumed.header().script.blake3, loaded.entry_blake3());
    assert_ne!(
        resumed.header().script.blake3,
        digest_of(Path::new(&script)).expect("replacement digest")
    );
}

#[cfg(unix)]
fn wait_for_resume_fifo_reader(fifo: &str) -> std::fs::File {
    use std::os::unix::fs::OpenOptionsExt;
    use std::time::{Duration, Instant};

    use rustix::fs::OFlags;
    use rustix::io::Errno;

    let mut options = std::fs::OpenOptions::new();
    options
        .write(true)
        .custom_flags(OFlags::NONBLOCK.bits().cast_signed());
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match options.open(fifo) {
            Ok(pipe) => return pipe,
            Err(error)
                if error.raw_os_error() == Some(Errno::NXIO.raw_os_error())
                    && Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(5));
            },
            Err(error) => panic!("CLI did not open the resume tape: {error}"),
        }
    }
}
