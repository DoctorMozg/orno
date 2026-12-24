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
                ("drain", "mcp_server_shutting_down"),
                ("drain", "mcp_server_exited"),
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
                "mcp_server_shutting_down",
                "mcp_server_exited",
                "run_finished"
            ]),
            "{types:?}"
        );
    }

    const RUN_EVENT_PIPELINE: &str = r#"
import { marker, probe, server } from "./host.js";

export const env = ["ORNO_TEST_ARG"];

export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 2, timeout_secs: 30 },
    agents: { probe },
    mcp_servers: { tape_probe: server },
    commands: { mark: { argv: marker } },
  };
}

export async function run(ctx) {
  const out = [];
  for (const a of ["one", ctx.env.ORNO_TEST_ARG]) out.push((await ctx.cmd.mark([a])).stdout.trim());
  if (ctx.env.ORNO_TEST_ARG === "y") {
    const reply = await ctx.agent.probe("live-after-miss");
    out.push(reply.text);
  }
  return out;
}
"#;

    fn rename_recorded_servers(source: &str) {
        let rewritten: Vec<String> = tape_lines(&fs::read(source).expect("read source tape"))
            .into_iter()
            .map(|mut line| {
                if line["type"] == "run_event" && line["event"].get("server").is_some() {
                    line["event"]["server"] = json!("recorded-only");
                }
                line.to_string()
            })
            .collect();
        fs::write(source, format!("{}\n", rewritten.join("\n"))).expect("rewrite source tape");
    }

    #[test]
    fn cli_resume_publishes_only_live_run_events() {
        let fixture = mcp_fixture(RUN_EVENT_PIPELINE);
        let source = fixture.file("source.ndjson");
        let destination = fixture.file("out.ndjson");
        orno()
            .env("ORNO_TEST_ARG", "x")
            .args(["run", &fixture.script(), "--record", &source])
            .assert()
            .success();
        rename_recorded_servers(&source);

        let resumed = scripted(
            &fixture,
            &json!([{"content": "live-ok", "finish_reason": "stop"}]),
        )
        .env("ORNO_TEST_ARG", "y")
        .args([
            "run",
            &fixture.script(),
            "--resume",
            &source,
            "--record",
            &destination,
        ])
        .assert()
        .success();
        let events = stream(&resumed.get_output().stdout);
        let lifecycle = server_lifecycle(&events);
        assert!(
            lifecycle
                .iter()
                .all(|event| event["server"] == "tape_probe"),
            "{lifecycle:?}"
        );
        let starts = lifecycle
            .iter()
            .filter(|event| event["type"] == "mcp_server_starting")
            .count();
        assert_eq!(starts, 1, "{lifecycle:?}");

        let written = fs::read(&destination).expect("read resumed tape");
        assert!(
            !String::from_utf8_lossy(&written).contains("recorded-only"),
            "a recorded run event reached the new tape"
        );
        let entries = tape_lines(&written);
        let recorded: Vec<&Value> = entries
            .iter()
            .filter(|line| line["type"] == "run_event")
            .map(|line| &line["event"])
            .collect();
        assert_eq!(recorded, lifecycle);
        for line in entries.iter().filter(|line| line["phase"] == "drain") {
            assert!(line["position"].is_u64(), "unpositioned drain line: {line}");
        }

        assert_combined_tape_replays(&fixture, &destination, &recorded);
    }

    fn server_lifecycle(events: &[Value]) -> Vec<&Value> {
        events
            .iter()
            .map(|envelope| &envelope["event"])
            .filter(|event| event.get("server").is_some())
            .collect()
    }

    /// The combined tape replays strictly, publishing its live lifecycle with no effects.
    fn assert_combined_tape_replays(fixture: &Fixture, tape: &str, recorded: &[&Value]) {
        clear_counters(fixture);
        let replayed = orno().args(["replay", tape]).assert().success();
        let events = stream(&replayed.get_output().stdout);
        assert_eq!(
            run_finished(&events)["output"],
            json!(["one", "y", "live-ok"])
        );
        assert_eq!(server_lifecycle(&events), recorded);
        assert_counters(fixture, "", "");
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
            "host": header["host"], "script": header["script"], "run_id": header["run_id"],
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
        let resumed_events = stream(&resume.get_output().stdout);
        assert!(server_lifecycle(&resumed_events).is_empty());
        let expected_non_mcp: Vec<&Value> = original
            .iter()
            .filter(|e| e["event"].get("server").is_none())
            .map(|e| &e["event"])
            .collect();
        let actual_non_mcp: Vec<&Value> = resumed_events.iter().map(|e| &e["event"]).collect();
        assert_eq!(actual_non_mcp, expected_non_mcp);
        assert_counters(&fixture, "", "");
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
        assert_counters(&fixture, "", "live-tail\n");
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
        let [after_prefix] = &charged[first_finished + 1..] else {
            panic!("expected only run_finished after parent#1: {charged:?}");
        };
        assert_eq!(after_prefix["event"]["type"], "run_finished");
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
    let resumed_script = resumed.header().script.as_ref().expect("cli recording");
    assert_eq!(resumed_script.blake3, loaded.entry_blake3());
    assert_ne!(
        resumed_script.blake3,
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

#[cfg(unix)]
mod interruption {
    use std::fs;
    use std::future::{Future, poll_fn};
    use std::io::{self, BufReader as StdBufReader};
    use std::os::unix::net::UnixStream;
    use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
    use std::path::{Path, PathBuf};
    use std::process::Stdio;
    use std::task::Poll;
    use std::time::{Duration, Instant};

    use rustix::io::Errno;
    use rustix::process::{Pid, Signal, kill_process, test_kill_process};
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt as _, BufReader, Lines};
    use tokio::process::{Child, ChildStderr, ChildStdout, Command};
    use tokio::time::{Instant as TokioInstant, sleep, timeout, timeout_at};

    use super::{Fixture, PROVIDER_KEY_ENVS, Value, stream};

    const STEP: Duration = Duration::from_secs(8);

    fn worker() -> Command {
        let mut command = Command::new(assert_cmd::cargo::cargo_bin!("orno"));
        for key in PROVIDER_KEY_ENVS {
            command.env_remove(key);
        }
        command
            .env_remove("ORNO_TEST_LLM_TRANSPORT")
            .env("TOKIO_WORKER_THREADS", "2")
            .env("RUST_LOG", "info")
            .env("TOKEN", "placeholder-token")
            .kill_on_drop(true);
        command
    }

    struct Live {
        child: Child,
        stdout: Lines<BufReader<ChildStdout>>,
        stderr: Lines<BufReader<ChildStderr>>,
        events: Vec<Value>,
    }

    impl Live {
        fn start(command: &mut Command) -> Self {
            let mut child = command
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            let stdout = BufReader::new(child.stdout.take().unwrap()).lines();
            let stderr = BufReader::new(child.stderr.take().unwrap()).lines();
            Self {
                child,
                stdout,
                stderr,
                events: Vec::new(),
            }
        }

        async fn through(&mut self, predicate: impl Fn(&Value) -> bool) {
            timeout(STEP, async {
                while let Some(line) = self.stdout.next_line().await.unwrap() {
                    let envelope: Value = serde_json::from_str(&line).unwrap();
                    let reached = predicate(&envelope["event"]);
                    self.events.push(envelope);
                    if reached {
                        return;
                    }
                }
                let mut diagnostic = Vec::new();
                while let Some(line) = self.stderr.next_line().await.unwrap() {
                    diagnostic.push(line);
                }
                panic!(
                    "worker exited before the expected event: {:?}\n{diagnostic:?}",
                    self.events
                );
            })
            .await
            .expect("worker reached event");
        }

        async fn diagnostic(&mut self, text: &str) {
            timeout(STEP, async {
                while let Some(line) = self.stderr.next_line().await.unwrap() {
                    if line.contains(text) {
                        return;
                    }
                }
                panic!("worker exited without diagnostic {text}");
            })
            .await
            .expect("worker emitted diagnostic");
        }

        fn signal(&self, signal: Signal) {
            let id = i32::try_from(self.child.id().unwrap()).unwrap();
            kill_process(Pid::from_raw(id).unwrap(), signal).unwrap();
        }

        async fn exit(mut self, code: i32) -> Vec<Value> {
            self.wait(code).await;
            self.events
        }

        async fn wait(&mut self, code: i32) {
            timeout(STEP, async {
                while let Some(line) = self.stdout.next_line().await.unwrap() {
                    self.events.push(serde_json::from_str(&line).unwrap());
                }
                let status = self.child.wait().await.unwrap();
                assert_eq!(status.code(), Some(code), "{:?}", self.events);
            })
            .await
            .expect("worker exited within the test bound");
        }
    }

    fn event_types(events: &[Value]) -> Vec<&str> {
        events
            .iter()
            .map(|line| line["event"]["type"].as_str().unwrap())
            .collect()
    }

    fn terminal(events: &[Value]) -> &Value {
        let mut ends = events
            .iter()
            .map(|line| &line["event"])
            .filter(|event| event["type"] == "run_finished");
        let end = ends.next().expect("one run_finished");
        assert!(ends.next().is_none(), "{events:?}");
        end
    }

    fn assert_interrupted(events: &[Value]) -> &Value {
        let end = terminal(events);
        assert_eq!(end["ok"], false, "{events:?}");
        assert!(
            end.get("output").is_none() && end.get("error").is_none(),
            "{end:?}"
        );
        let failed: Vec<_> = events
            .iter()
            .map(|line| &line["event"])
            .filter(|event| event["type"] == "node_finished" && event["ok"] == false)
            .map(|event| event["node_id"].as_str().unwrap())
            .chain(std::iter::once("<interrupted>"))
            .collect();
        assert_eq!(end["failed_nodes"], json!(failed), "{events:?}");
        end
    }

    fn lines(path: &str) -> Vec<Value> {
        fs::read_to_string(path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn write_lines(path: &str, entries: &[Value]) {
        use std::io::Write as _;

        let mut file = io::BufWriter::new(fs::File::create(path).unwrap());
        for entry in entries {
            writeln!(file, "{entry}").unwrap();
        }
        file.flush().unwrap();
    }

    fn marker(entries: &[Value]) -> &Value {
        let mut markers = entries
            .iter()
            .filter(|value| value["type"] == "interrupted");
        let marker = markers.next().expect("durable interruption marker");
        assert!(markers.next().is_none());
        marker
    }

    async fn run_command(command: &mut Command, code: i32) -> Vec<Value> {
        let output = timeout(STEP, command.output())
            .await
            .expect("bounded command")
            .unwrap();
        assert_eq!(output.status.code(), Some(code), "{output:?}");
        stream(&output.stdout)
    }

    async fn replay(tape: &str, code: i32) -> Vec<Value> {
        run_command(worker().args(["replay", tape]), code).await
    }

    async fn fixture_file(path: &str) {
        timeout(STEP, async {
            while !Path::new(path).exists() {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("fixture reached its gate");
    }

    #[tokio::test]
    async fn pending_promise_without_outstanding_calls_replays_without_waiting_for_its_deadline() {
        let fixture = Fixture::new(
            r#"
            await ctx.cmd.echo(["settled"]);
            console.info("recording-fixture-reached-pending-promise");
            await new Promise(() => {});
        "#,
        );
        let tape = fixture.file("pending.ndjson");
        let mut run = Live::start(worker().args(["run", &fixture.script(), "--record", &tape]));
        run.diagnostic("recording-fixture-reached-pending-promise")
            .await;
        run.signal(Signal::TERM);
        let live = run.exit(143).await;
        let entries = lines(&tape);
        assert_eq!(marker(&entries)["stage"], "during_script");
        assert!(entries.iter().all(|line| line["result"] != "unsettled"));
        let offline = replay(&tape, 1).await;
        assert_eq!(
            assert_interrupted(&live)["usage"],
            assert_interrupted(&offline)["usage"]
        );
    }

    const PROVIDER: &str = r#"
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import json, sys, time

root = Path(sys.argv[1])
class Provider(BaseHTTPRequestHandler):
    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        model = request["model"]
        with (root / (model + ".requests")).open("a") as file:
            file.write("entered\n")
        mode = (root / "hold").read_text()
        tokens = int((root / "tokens").read_text())
        deadline = time.monotonic() + 30
        while mode == model and (root / "hold").read_text() == mode and time.monotonic() < deadline:
            time.sleep(0.01)
        response = json.dumps({
            "id":"fixture", "object":"chat.completion", "created":1, "model":model,
            "choices":[{"index":0, "message":{"role":"assistant", "content": model}, "finish_reason":"stop"}],
            "usage":{"prompt_tokens":tokens, "completion_tokens":1, "total_tokens":tokens + 1},
        }).encode()
        try:
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(response)))
            self.end_headers()
            self.wfile.write(response)
        except (BrokenPipeError, ConnectionResetError):
            pass
    def log_message(self, *_):
        pass
server = ThreadingHTTPServer(("127.0.0.1", 0), Provider)
(root / "provider.port").write_text(str(server.server_port))
server.serve_forever()
"#;

    const PAIR: &str = r#"
import { prompt } from "./payload.js";
import { plan } from "./plan.js";
export { plan };
export async function run(ctx) {
    return await Promise.all([ctx.agent.first(prompt), ctx.agent.second("second prompt")]);
}
"#;

    fn agent(model: &str, tools: &[&str]) -> Value {
        json!({"provider": "openai", "model": model, "allowed_tools": tools,
               "policy": {"max_iterations": 1, "max_total_tokens": 1000, "max_tool_calls": 1,
                          "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false}})
    }

    async fn start_provider(fixture: &Fixture, held: &str, max_total_tokens: Option<u64>) -> Child {
        fs::write(fixture.file("hold"), held).unwrap();
        let prompt_tokens = if max_total_tokens.is_some() { "3" } else { "6" };
        fs::write(fixture.file("tokens"), prompt_tokens).unwrap();
        let provider = Command::new("python3")
            .args(["-c", PROVIDER, &fixture.dir.path().display().to_string()])
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let port_file = fixture.file("provider.port");
        let port = timeout(STEP, async {
            loop {
                if let Ok(port) = fs::read_to_string(&port_file)
                    && let Ok(port) = port.parse::<u16>()
                {
                    return port;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("fixture provider is listening");
        let tools: &[&str] = if max_total_tokens.is_some() {
            &["mcp.server.*"]
        } else {
            &[]
        };
        let mut agents = serde_json::Map::new();
        for model in ["first", "second"] {
            let mut config = agent(model, tools);
            config["base_url"] = json!(format!("http://127.0.0.1:{port}/v1"));
            agents.insert(model.to_owned(), config);
        }
        let mut plan =
            json!({"budget": {"max_agent_calls": 2, "timeout_secs": 30}, "agents": agents});
        if let Some(limit) = max_total_tokens {
            plan["budget"]["max_total_tokens"] = json!(limit);
            plan["mcp_servers"] = json!({
                "server": {"transport": "stdio", "effect": "read_only",
                           "command": ["python3", "-c", MCP, fixture.file("draining"), fixture.file("release")]}
            });
        }
        fs::write(
            fixture.file("plan.js"),
            format!("export function plan() {{ return {plan}; }}"),
        )
        .unwrap();
        fs::write(
            fixture.file("payload.js"),
            "export const prompt = 'original prompt';",
        )
        .unwrap();
        provider
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "one fixture observes recording, both replay modes and live resume"
    )]
    async fn interrupted_parallel_calls_replay_in_order_and_resume_at_the_first_miss() {
        for (held, settled, resumed_tokens) in [("first", "second", 22), ("second", "first", 18)] {
            let fixture = Fixture::from_source(PAIR);
            let _provider = start_provider(&fixture, held, None).await;
            let tape = fixture.file("parallel.ndjson");
            let mut run = Live::start(worker().env("OPENAI_API_KEY", "fixture-key").args([
                "run",
                &fixture.script(),
                "--record",
                &tape,
            ]));
            let settled_id = format!("{settled}#1");
            run.through(|event| event["type"] == "node_finished" && event["node_id"] == settled_id)
                .await;
            fixture_file(&fixture.file(&format!("{held}.requests"))).await;
            run.signal(Signal::INT);
            let live = run.exit(130).await;
            let usage = &assert_interrupted(&live)["usage"];
            assert_eq!(usage["total_tokens"], 7);
            let mut entries = lines(&tape);
            assert_eq!(marker(&entries)["stage"], "during_script");
            let held_id = format!("{held}#1");
            let call = |id: &str| entries.iter().find(|line| line["node_id"] == id).unwrap();
            assert_eq!(call(&held_id)["result"], "unsettled");
            assert!(call(&settled_id)["result"].get("resolved").is_some());

            let ordered = replay(&tape, 1).await;
            assert_eq!(assert_interrupted(&ordered)["usage"], *usage);
            let terminals = |events: &[Value]| {
                events
                    .iter()
                    .filter(|line| line["event"]["type"] == "node_finished")
                    .count()
            };
            assert_eq!(terminals(&ordered), 2);
            assert_eq!(
                ordered
                    .iter()
                    .filter(|line| line["event"]["type"] == "node_finished")
                    .map(|line| &line["event"])
                    .collect::<Vec<_>>(),
                live.iter()
                    .filter(|line| line["event"]["type"] == "node_finished")
                    .map(|line| &line["event"])
                    .collect::<Vec<_>>()
            );
            for entry in &mut entries {
                entry.as_object_mut().unwrap().remove("order");
            }
            assert_no_drain(&entries);
            let fallback = fixture.file("fallback.ndjson");
            write_lines(&fallback, &entries);
            let unordered = replay(&fallback, 1).await;
            assert_eq!(assert_interrupted(&unordered)["usage"], *usage);
            assert_eq!(terminals(&unordered), 2);

            fs::write(fixture.file("hold"), "").unwrap();
            fs::write(fixture.file("tokens"), "10").unwrap();
            let resumed = run_command(
                worker().env("OPENAI_API_KEY", "fixture-key").args([
                    "run",
                    &fixture.script(),
                    "--resume",
                    &tape,
                ]),
                0,
            )
            .await;
            assert_eq!(terminal(&resumed)["ok"], true);
            assert_eq!(terminal(&resumed)["usage"]["total_tokens"], resumed_tokens);
            for model in ["first", "second"] {
                let invocations =
                    fs::read_to_string(fixture.file(&format!("{model}.requests"))).unwrap();
                let expected = if held == "second" && model == "first" {
                    1
                } else {
                    2
                };
                assert_eq!(invocations.lines().count(), expected);
            }

            fs::write(
                fixture.file("payload.js"),
                "export const prompt = 'altered prompt';",
            )
            .unwrap();
            let miss = run_command(
                worker().args(["replay", &tape, "--script", &fixture.script()]),
                1,
            )
            .await;
            assert_eq!(terminal(&miss)["error"]["kind"], "replay_miss");
        }
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "test setup and assertions cover two distinct startup states"
    )]
    async fn strict_replay_stops_at_the_recorded_startup_boundary() {
        for ready_server in [false, true] {
            let fixture = Fixture::from_source(
                r#"
import { plan } from "./plan.js";
export { plan };
export async function run(ctx) {
    await ctx.cmd.unexpected();
}
"#,
            );
            let mut servers = serde_json::Map::new();
            let mut tools = vec!["mcp.pending.*"];
            if ready_server {
                tools.push("mcp.first.*");
                let first = json!({
                    "transport": "stdio", "effect": "read_only",
                    "command": ["python3", "-c", MCP, fixture.file("draining"), fixture.file("release")],
                });
                servers.insert("first".into(), first);
                fs::write(fixture.file("release"), "").unwrap();
            }
            servers.insert(
                "pending".into(),
                json!({
                    "transport": "stdio", "effect": "read_only",
                    "command": ["sh", "-c", r#"read -r line && touch "$1" && exec sleep 30"#,
                                "fixture", fixture.file("waiting_for_initialize")],
                }),
            );
            let plan = json!({
                "budget": {"max_agent_calls": 1, "timeout_secs": 30},
                "agents": {"probe": agent("probe", &tools)}, "mcp_servers": servers,
                "commands": {"unexpected": {"argv": ["touch", fixture.file("unexpected")]}},
            });
            fs::write(
                fixture.file("plan.js"),
                format!("export function plan() {{ return {plan}; }}"),
            )
            .unwrap();
            let tape = fixture.file("startup.ndjson");
            let run = Live::start(worker().args(["run", &fixture.script(), "--record", &tape]));
            fixture_file(&fixture.file("waiting_for_initialize")).await;
            run.signal(Signal::INT);
            let live = run.exit(130).await;
            assert_interrupted(&live);
            let entries = lines(&tape);
            assert_eq!(
                marker(&entries),
                &json!({"type":"interrupted", "stage":"before_script", "run_started":false})
            );
            assert!(!entries.iter().any(|line| line["phase"] == "drain"));
            let offline = replay(&tape, 1).await;
            let expected = if ready_server {
                vec![
                    "mcp_server_starting",
                    "mcp_server_handshaked",
                    "mcp_server_starting",
                    "mcp_server_shutting_down",
                    "mcp_server_exited",
                ]
            } else {
                vec!["mcp_server_starting"]
            };
            assert_eq!(event_types(&offline), expected);
            assert!(!Path::new(&fixture.file("unexpected")).exists());
        }
    }

    #[derive(Default)]
    struct StartGate {
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl orno_core::events::EventSink for StartGate {
        async fn record(&self, event: orno_core::events::Event) {
            if matches!(event, orno_core::events::Event::RunStarted { .. }) {
                self.entered.notify_one();
                self.release.notified().await;
            }
        }
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "the test records and replays a run held before VM dispatch"
    )]
    async fn interruption_after_run_started_before_dispatch_replays_an_empty_drain() {
        use std::collections::BTreeMap;
        use std::future::pending;
        use std::sync::Arc;

        use orno_core::agent::cancel_pair;
        use orno_core::events::Redactor;
        use orno_core::execution::{
            RunBindings, RunBuilder, ScriptRef, ScriptTape, TAPE_FORMAT_VERSION, TapeHeader,
            TapeHost, TapeRecorder, new_run_id,
        };
        use orno_core::pipeline::PipelineSpec;
        use orno_core::script::{ScriptLimits, ScriptVm};

        let fixture = Fixture::new("await ctx.cmd.echo(['must not dispatch']);");
        let vm = ScriptVm::load_async(Path::new(&fixture.script()), &ScriptLimits::default())
            .await
            .unwrap();
        let plan = vm.plan_async(BTreeMap::new()).await.unwrap();
        let spec = PipelineSpec::from_plan_value(plan, &["TOKEN".to_owned()]).unwrap();
        let redactor = Arc::new(Redactor::default());
        let sink = Arc::new(StartGate::default());
        let values = BTreeMap::from([("TOKEN".to_owned(), "placeholder-token".to_owned())]);
        let tape = fixture.file("before-dispatch.ndjson");
        let run_id = new_run_id();
        let recorder = TapeRecorder::create(
            Path::new(&tape),
            TapeHeader {
                format_version: TAPE_FORMAT_VERSION,
                host: TapeHost::Cli,
                workflow: None,
                script: Some(ScriptRef {
                    path: "pipeline.js".to_owned(),
                    blake3: vm.entry_blake3().to_owned(),
                }),
                run_id: run_id.clone(),
                clock_ms: 0.0,
                env: BTreeMap::new(),
                policy_digest: None,
                refused: None,
            },
            sink.clone(),
        )
        .await
        .unwrap();
        let prepared = RunBuilder::new(spec, sink.clone(), redactor)
            .preflight(&values)
            .unwrap()
            .start(
                RunBindings {
                    run_id,
                    env: BTreeMap::new(),
                    clock_ms: 0.0,
                    started_at: tokio::time::Instant::now(),
                    tape: ScriptTape {
                        recorder: Some(recorder),
                        replay: None,
                    },
                },
                pending(),
            )
            .await
            .unwrap();
        let (handle, signal) = cancel_pair();
        let mut live = std::pin::pin!(prepared.run(&vm, &signal));
        tokio::select! {
            early = &mut live => panic!("run did not wait for dispatch: {early:?}"),
            entered = timeout(STEP, sink.entered.notified()) => entered.unwrap(),
        }
        handle.cancel();
        sink.release.notify_one();
        assert!(timeout(STEP, live).await.unwrap().started);
        let entries = lines(&tape);
        assert!(
            !entries
                .iter()
                .any(|entry| entry["type"] == "call" || entry["phase"] == "drain")
        );
        assert_eq!(
            marker(&entries),
            &json!({"type":"interrupted", "stage":"before_script", "run_started":true})
        );
        let offline = replay(&tape, 1).await;
        assert_eq!(event_types(&offline), ["run_started", "run_finished"]);
        assert_eq!(assert_interrupted(&offline)["usage"]["total_tokens"], 0);
    }

    #[tokio::test]
    async fn interrupted_single_call_records_one_tombstone_and_resumes_live() {
        let fixture = Fixture::from_source(
            r#"
export function plan() {
    return {budget: {max_agent_calls: 1, timeout_secs: 30},
            commands: {held: {argv: ["sh", "-c", "touch entered; if [ ! -f release ]; then exec sleep 30; fi"]}}};
}
export async function run(ctx) {
    return (await ctx.cmd.held()).ok;
}
"#,
        );
        let tape = fixture.file("held.ndjson");
        let run = Live::start(worker().current_dir(fixture.dir.path()).args([
            "run",
            &fixture.script(),
            "--record",
            &tape,
        ]));
        fixture_file(&fixture.file("entered")).await;
        run.signal(Signal::INT);
        let events = run.exit(130).await;
        let live = assert_interrupted(&events);
        let mut entries = lines(&tape);
        assert_eq!(marker(&entries)["stage"], "during_script");
        for entry in &mut entries {
            entry.as_object_mut().unwrap().remove("order");
        }
        assert_no_drain(&entries);
        for strict in [tape.clone(), fixture.file("call-block.ndjson")] {
            if strict != tape {
                write_lines(&strict, &entries);
            }
            let replayed = replay(&strict, 1).await;
            assert_eq!(assert_interrupted(&replayed)["usage"], live["usage"]);
            assert_eq!(
                event_types(&replayed),
                [
                    "run_started",
                    "node_started",
                    "node_finished",
                    "run_finished"
                ]
            );
        }
        fs::remove_file(fixture.file("entered")).unwrap();
        fs::write(fixture.file("release"), "").unwrap();
        let resumed = run_command(
            worker().current_dir(fixture.dir.path()).args([
                "run",
                &fixture.script(),
                "--resume",
                &tape,
            ]),
            0,
        )
        .await;
        assert_eq!(terminal(&resumed)["output"], true);
        assert!(Path::new(&fixture.file("entered")).exists());
    }

    const MCP: &str = r#"
import atexit, json, os, pathlib, signal, sys, time
root = pathlib.Path(sys.argv[2]).parent
atexit.register((root / "mcp-exited").touch)
pid_marker = root / "mcp-pid.tmp"
pid_marker.write_text(str(os.getpid()))
pid_marker.replace(root / "mcp-pid")
signal.signal(signal.SIGTERM, signal.SIG_IGN)
for line in sys.stdin:
    request = json.loads(line)
    if request["method"] == "initialize":
        result = {"protocolVersion":"2024-11-05","capabilities":{"tools":{}},
                  "serverInfo":{"name":"fixture","version":"1"}}
    elif request["method"] == "tools/list":
        result = {"tools":[]}
    else:
        continue
    print(json.dumps({"jsonrpc":"2.0","id":request["id"],"result":result}), flush=True)
pathlib.Path(sys.argv[1]).touch()
release = pathlib.Path(sys.argv[2])
deadline = time.monotonic() + 20
while not release.exists() and time.monotonic() < deadline:
    time.sleep(0.005)
"#;

    fn isolate_git_command(command: &mut std::process::Command, repo: &Path) {
        for (key, _) in std::env::vars_os() {
            if key
                .to_string_lossy()
                .to_ascii_uppercase()
                .starts_with("GIT_")
            {
                command.env_remove(key);
            }
        }
        command
            .env("HOME", repo)
            .env("XDG_CONFIG_HOME", repo)
            .env("GIT_CONFIG_NOSYSTEM", "1");
    }

    fn git_fixture(repo: &Path) {
        for args in [
            vec!["init", "--quiet"],
            vec!["commit", "--quiet", "--allow-empty", "-m", "fixture"],
        ] {
            let mut command = std::process::Command::new("git");
            isolate_git_command(&mut command, repo);
            let output = command
                .current_dir(repo)
                .args([
                    "-c",
                    "user.name=Fixture",
                    "-c",
                    "user.email=fixture@example.test",
                    "-c",
                    "commit.gpgsign=false",
                    "-c",
                    "core.hooksPath=/dev/null",
                ])
                .args(args)
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
        }
    }

    fn mcp_drain_fixture(max_total_tokens: Option<u64>) -> Fixture {
        let fixture = Fixture::from_source(
            r#"
import { extra } from "./payload.js";
import { plan } from "./plan.js";
export { plan };
export async function run(ctx) {
    await ctx.worktree.create({name: "candidate"});
    await ctx.cmd.failure();
    const result = await ctx.agent.primary("spend");
    if (extra) await ctx.cmd.failure();
    return result.text;
}
"#,
        );
        git_fixture(fixture.dir.path());
        fs::write(fixture.file("payload.js"), "export const extra = false;").unwrap();
        let mut declaration = mcp_drain_plan(&fixture);
        if let Some(limit) = max_total_tokens {
            declaration["budget"]["max_total_tokens"] = json!(limit);
        }
        write_mcp_drain_plan(&fixture, &declaration);
        fixture
    }

    fn mcp_drain_plan(fixture: &Fixture) -> Value {
        json!({
            "budget": {"max_agent_calls": 1, "timeout_secs": 30},
            "git": {"repo": ".", "max_worktrees": 1},
            "agents": {"primary": agent("fixture", &["mcp.server.*"])},
            "commands": {"failure": {"argv": ["sh", "-c", "exit 2"]}},
            "mcp_servers": {
                "server": {"transport": "stdio", "effect": "read_only",
                           "command": ["python3", "-c", MCP, fixture.file("draining"), fixture.file("release")]},
            },
        })
    }

    fn write_mcp_drain_plan(fixture: &Fixture, declaration: &Value) {
        fs::write(
            fixture.file("plan.js"),
            format!("export function plan() {{ return {declaration}; }}"),
        )
        .unwrap();
        fs::write(
            fixture.file("replies.json"),
            json!([{
                "content": "paid", "finish_reason": "stop",
                "usage": {"prompt_tokens": 4, "completion_tokens": 3, "total_tokens": 7},
            }])
            .to_string(),
        )
        .unwrap();
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "one fixture verifies live cleanup and strict and legacy replay"
    )]
    async fn managed_drain_precedes_terminal_and_commits_the_worktree_outcome() {
        for interrupted in [true, false] {
            let fixture = mcp_drain_fixture(None);
            let tape = fixture.file("drain.ndjson");
            let mut run = Live::start(
                worker()
                    .current_dir(fixture.dir.path())
                    .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
                    .env("ORNO_TEST_SCRIPTED_TAPE", fixture.file("replies.json"))
                    .args(["run", &fixture.script(), "--record", &tape]),
            );
            run.through(|event| event["type"] == "mcp_server_shutting_down")
                .await;
            fixture_file(&fixture.file("draining")).await;
            assert!(!event_types(&run.events).contains(&"run_finished"));
            let worktree = run
                .events
                .iter()
                .find(|line| line["event"]["type"] == "worktree_created")
                .unwrap();
            let worktree = PathBuf::from(worktree["event"]["path"].as_str().unwrap());
            assert!(worktree.is_dir());
            if interrupted {
                run.signal(Signal::TERM);
                run.diagnostic("SIGTERM received").await;
            }
            fs::write(fixture.file("release"), "").unwrap();
            let live = run.exit(if interrupted { 143 } else { 0 }).await;
            assert!(event_types(&live).ends_with(&[
                "mcp_server_shutting_down",
                "mcp_server_exited",
                "run_finished"
            ]));
            let entries = lines(&tape);
            let end = terminal(&live);
            assert_eq!(end["usage"]["total_tokens"], 7);
            assert_eq!(worktree.exists(), interrupted);

            let offline = replay(&tape, i32::from(interrupted)).await;
            let replayed = terminal(&offline);
            assert!(event_types(&offline).ends_with(&[
                "mcp_server_shutting_down",
                "mcp_server_exited",
                "run_finished"
            ]));
            assert_eq!(replayed["usage"], end["usage"]);
            assert!(replayed.get("kept_worktrees").is_none());
            if interrupted {
                assert_eq!(
                    assert_interrupted(&live)["failed_nodes"],
                    json!(["failure#1", "<interrupted>"])
                );
                assert_eq!(
                    assert_interrupted(&offline)["failed_nodes"],
                    end["failed_nodes"]
                );
                assert_eq!(end["kept_worktrees"], json!([worktree]));
                assert_eq!(
                    marker(&entries),
                    &json!({"type":"interrupted", "stage":"after_script", "run_started":true})
                );
                fs::write(fixture.file("payload.js"), "export const extra = true;").unwrap();
                let miss = run_command(
                    worker().args(["replay", &tape, "--script", &fixture.script()]),
                    1,
                )
                .await;
                assert_eq!(terminal(&miss)["error"]["kind"], "replay_miss");
            } else {
                assert_eq!(end["ok"], true);
                assert_eq!(replayed["ok"], true);
                let legacy_entries: Vec<_> = entries
                    .into_iter()
                    .map(|mut entry| {
                        if entry["phase"] == "drain" {
                            entry["phase"] = json!("after");
                            let position = entry.as_object_mut().unwrap().remove("position");
                            assert!(position.is_some_and(|p| p.is_u64()), "{entry}");
                        }
                        entry
                    })
                    .collect();
                let legacy = fixture.file("legacy.ndjson");
                write_lines(&legacy, &legacy_entries);
                assert!(event_types(&replay(&legacy, 0).await).ends_with(&[
                    "run_finished",
                    "mcp_server_shutting_down",
                    "mcp_server_exited"
                ]));
            }
        }
    }

    #[tokio::test]
    async fn stalled_file_stdout_exits_after_committed_drain_on_sigint() {
        assert_stalled_file_stdout_exit(Signal::INT, "SIGINT received", 130).await;
    }

    #[tokio::test]
    async fn stalled_file_stdout_exits_after_committed_drain_on_sigterm() {
        assert_stalled_file_stdout_exit(Signal::TERM, "SIGTERM received", 143).await;
    }

    enum PausedReader {
        Resume,
        SignalThenResume,
        SignalAndStayPaused(Signal),
        Close,
    }

    const STREAM_WRITE_FAILED: &str =
        "event stream write failed (downstream closed?); run output is incomplete";

    #[tokio::test]
    async fn paused_file_stdout_resumes() {
        assert_paused_file_stdout(PausedReader::Resume).await;
    }

    #[tokio::test]
    async fn paused_file_stdout_resumes_after_sigterm() {
        assert_paused_file_stdout(PausedReader::SignalThenResume).await;
    }

    #[tokio::test]
    async fn paused_file_stdout_stays_paused_after_sigint() {
        assert_paused_file_stdout(PausedReader::SignalAndStayPaused(Signal::INT)).await;
    }

    #[tokio::test]
    async fn paused_file_stdout_stays_paused_after_sigterm() {
        assert_paused_file_stdout(PausedReader::SignalAndStayPaused(Signal::TERM)).await;
    }

    #[tokio::test]
    async fn paused_file_stdout_reader_closes() {
        assert_paused_file_stdout(PausedReader::Close).await;
    }

    async fn assert_paused_file_stdout(reader: PausedReader) {
        let fixture = Fixture::new(r#"await ctx.cmd.echo(); return "x".repeat(300000);"#);
        let tape = fixture.file("paused.ndjson");
        let mut command = worker();
        command.args(["run", &fixture.script()]);
        if matches!(reader, PausedReader::SignalThenResume) {
            command.args(["--record", &tape]);
        }
        let mut child = command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdout = child.stdout.take().unwrap();
        let stderr = child.stderr.take().unwrap();
        let mut diagnostics = Vec::new();
        let attempt = catch_fixture_panic(async {
            let mut receive = await_stdout_pause(&mut child, stderr, &mut diagnostics).await;

            match reader {
                PausedReader::Resume | PausedReader::SignalThenResume => {
                    if matches!(reader, PausedReader::SignalThenResume) {
                        let sent_at = TokioInstant::now();
                        signal_child(&child, Signal::TERM).unwrap();
                        await_paused_diagnostic(&mut receive, &mut diagnostics, "SIGTERM received")
                            .await;
                        assert_alive_during_signal_grace(&mut child, sent_at).await;
                    }
                    assert_complete_stdout(&mut child, &mut stdout).await;
                    if matches!(reader, PausedReader::SignalThenResume) {
                        assert_uninterrupted_tape(&tape);
                    }
                },
                PausedReader::SignalAndStayPaused(_) | PausedReader::Close => {
                    let sent_at = if let PausedReader::SignalAndStayPaused(signal) = reader {
                        let sent_at = TokioInstant::now();
                        signal_child(&child, signal).unwrap();
                        assert_alive_during_signal_grace(&mut child, sent_at).await;
                        Some(sent_at)
                    } else {
                        drop(stdout);
                        None
                    };
                    let status = wait_for_failed_stdout_exit(&mut child, sent_at).await;
                    await_paused_diagnostic(&mut receive, &mut diagnostics, STREAM_WRITE_FAILED)
                        .await;
                    assert_eq!(status.code(), Some(1), "{diagnostics:#?}");
                },
            }
        })
        .await;
        if let Err(panic) = attempt {
            match timeout(STEP, child.kill()).await {
                Ok(Ok(())) => {},
                Ok(Err(error)) => report_cleanup_error(&format!("reaping the CLI: {error}")),
                Err(error) => report_cleanup_error(&format!("reaping the CLI: {error}")),
            }
            resume_unwind(panic);
        }
    }

    fn assert_uninterrupted_tape(tape: &str) {
        assert!(lines(tape).iter().all(|line| line["type"] != "interrupted"));
    }

    async fn assert_alive_during_signal_grace(child: &mut Child, sent_at: TokioInstant) {
        tokio::time::sleep_until(sent_at + Duration::from_secs(1)).await;
        let status = child.try_wait().unwrap();
        assert!(
            status.is_none(),
            "worker exited during the signal grace: {status:?}"
        );
    }

    async fn wait_for_failed_stdout_exit(
        child: &mut Child,
        sent_at: Option<TokioInstant>,
    ) -> std::process::ExitStatus {
        let deadline = sent_at.unwrap_or_else(TokioInstant::now) + Duration::from_secs(5);
        let status = timeout_at(deadline, child.wait())
            .await
            .expect("bounded exit with stdout blocked or closed")
            .unwrap();
        if let Some(sent_at) = sent_at {
            let elapsed = sent_at.elapsed();
            assert!(
                elapsed >= Duration::from_secs(2),
                "worker exited after {elapsed:?} with {status}, before the signal grace elapsed"
            );
        }
        status
    }

    async fn await_stdout_pause(
        child: &mut Child,
        stderr: ChildStderr,
        diagnostics: &mut Vec<String>,
    ) -> tokio::sync::mpsc::UnboundedReceiver<String> {
        let mut stderr = BufReader::new(stderr).lines();
        let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
        let stderr_task = tokio::spawn(async move {
            while let Some(line) = stderr.next_line().await.unwrap() {
                if send.send(line).is_err() {
                    break;
                }
            }
        });
        await_paused_diagnostic(&mut receive, diagnostics, "run finished").await;
        sleep(Duration::from_secs(3)).await;
        let status = child.try_wait().unwrap();
        if status.is_some() {
            timeout(STEP, stderr_task)
                .await
                .expect("bounded stderr drain after exit")
                .unwrap();
            while let Ok(line) = receive.try_recv() {
                diagnostics.push(line);
            }
            panic!(
                "worker exited during the 3-second stdout pause: {status:?}
{diagnostics:#?}"
            );
        }
        receive
    }

    async fn assert_complete_stdout(child: &mut Child, stdout: &mut ChildStdout) {
        use tokio::io::AsyncReadExt as _;

        let mut bytes = Vec::new();
        timeout(STEP, stdout.read_to_end(&mut bytes))
            .await
            .expect("bounded stdout drain")
            .unwrap();
        let status = timeout(STEP, child.wait())
            .await
            .expect("bounded successful exit")
            .unwrap();
        assert_eq!(status.code(), Some(0));
        let events = stream(&bytes);
        let end = terminal(&events);
        assert_eq!(end, &events.last().unwrap()["event"]);
        assert_eq!(end["ok"], true);
        assert_eq!(end["output"], "x".repeat(300_000));
    }

    async fn await_paused_diagnostic(
        receive: &mut tokio::sync::mpsc::UnboundedReceiver<String>,
        diagnostics: &mut Vec<String>,
        expected: &str,
    ) {
        timeout(STEP, async {
            while let Some(line) = receive.recv().await {
                let matched = line.contains(expected);
                diagnostics.push(line);
                if matched {
                    return;
                }
            }
            panic!("worker exited without {expected:?}: {diagnostics:#?}");
        })
        .await
        .unwrap_or_else(|_| panic!("worker did not emit {expected:?}: {diagnostics:#?}"));
    }

    fn start_stalled_mcp_run(fixture: &Fixture, tape: &str, writer: &UnixStream) -> Child {
        use std::os::fd::OwnedFd;

        let stdout = Stdio::from(OwnedFd::from(writer.try_clone().unwrap()));
        let mut command = worker();
        isolate_git_command(command.as_std_mut(), fixture.dir.path());
        command
            .current_dir(fixture.dir.path())
            .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
            .env("ORNO_TEST_SCRIPTED_TAPE", fixture.file("replies.json"))
            .args(["run", &fixture.script(), "--record", tape])
            .stdout(stdout)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    }

    async fn assert_stalled_file_stdout_exit(signal: Signal, diagnostic: &str, code: i32) {
        let fixture = mcp_drain_fixture(None);
        let tape = fixture.file("stalled.ndjson");
        let (reader, mut writer) = UnixStream::pair().unwrap();
        let mut child = start_stalled_mcp_run(&fixture, &tape, &writer);
        let mut reader = StdBufReader::new(reader);
        let mut signal_sent = false;
        let attempt = catch_fixture_panic(async {
            let mut stderr = BufReader::new(child.stderr.take().unwrap()).lines();
            let worktree = read_worktree_before_mcp_shutdown(&mut reader);
            assert!(worktree.is_dir());
            fixture_file(&fixture.file("draining")).await;

            fill_stdout(&mut writer);
            // Five seconds for drain, two for terminal publication and three for scheduling.
            let deadline = TokioInstant::now() + Duration::from_secs(10);
            signal_child(&child, signal).unwrap();
            signal_sent = true;
            await_stalled_signal(&mut stderr, diagnostic, deadline).await;
            fs::write(fixture.file("release"), "").unwrap();

            let status = timeout_at(deadline, child.wait())
                .await
                .expect("committed signal exit hung with stdout full and open")
                .unwrap();
            assert!(
                TokioInstant::now() <= deadline,
                "committed signal exit exceeded the stalled stdout deadline"
            );
            assert_eq!(status.code(), Some(code));
            assert_fixture_peer_exited(&fixture, "mcp").await;
            worktree
        })
        .await;
        drop(reader);
        drop(writer);
        let worktree = match attempt {
            Ok(worktree) => worktree,
            Err(panic) => {
                reap_failed_mcp_run(&mut child, &fixture, signal_sent).await;
                resume_unwind(panic);
            },
        };

        assert!(
            worktree.is_dir(),
            "committed interruption retains the worktree"
        );
        let entries = lines(&tape);
        assert_eq!(marker(&entries)["stage"], "after_script");
        assert_eq!(marker(&entries)["run_started"], true);
        let offline = replay(&tape, 1).await;
        let end = assert_interrupted(&offline);
        assert_eq!(end["usage"]["total_tokens"], 7);
        assert_eq!(end["failed_nodes"], json!(["failure#1", "<interrupted>"]));
    }

    async fn await_stalled_signal(
        stderr: &mut Lines<BufReader<ChildStderr>>,
        diagnostic: &str,
        deadline: TokioInstant,
    ) {
        timeout_at(deadline, async {
            while let Some(line) = stderr.next_line().await.unwrap() {
                if line.contains(diagnostic) {
                    assert!(
                        TokioInstant::now() <= deadline,
                        "first signal was acknowledged after the stalled stdout deadline"
                    );
                    return;
                }
            }
            panic!("worker exited without acknowledging {diagnostic}");
        })
        .await
        .expect("first signal was not acknowledged before the stalled stdout deadline");
    }

    async fn catch_fixture_panic<F: Future>(future: F) -> std::thread::Result<F::Output> {
        let mut future = std::pin::pin!(future);
        poll_fn(
            |cx| match catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(cx))) {
                Ok(poll) => poll.map(Ok),
                Err(panic) => Poll::Ready(Err(panic)),
            },
        )
        .await
    }

    fn signal_child(child: &Child, signal: Signal) -> rustix::io::Result<()> {
        let Some(id) = child.id() else {
            return Ok(());
        };
        let pid = i32::try_from(id)
            .ok()
            .and_then(Pid::from_raw)
            .ok_or(Errno::INVAL)?;
        kill_process(pid, signal)
    }

    async fn reap_failed_mcp_run(child: &mut Child, fixture: &Fixture, signal_sent: bool) {
        release_fixture_peer(fixture, "release");
        let reaped = (signal_sent || signal_child(child, Signal::TERM).is_ok())
            && matches!(
                timeout(Duration::from_secs(2), child.wait()).await,
                Ok(Ok(_))
            );
        if !reaped {
            match timeout(STEP, child.kill()).await {
                Ok(Ok(())) => {},
                Ok(Err(error)) => report_cleanup_error(&format!("reaping the CLI: {error}")),
                Err(error) => report_cleanup_error(&format!("reaping the CLI: {error}")),
            }
        }
        if let Err(error) = wait_for_fixture_peer(fixture, "mcp").await {
            report_cleanup_error(&error);
        }
    }

    fn release_fixture_peer(fixture: &Fixture, gate: &str) {
        if let Err(error) = fs::write(fixture.file(gate), "") {
            report_cleanup_error(&format!("opening the {gate} fixture gate: {error}"));
        }
    }

    async fn assert_fixture_peer_exited(fixture: &Fixture, peer: &str) {
        assert!(
            wait_for_fixture_peer(fixture, peer).await.unwrap(),
            "{peer} fixture peer recorded its PID"
        );
    }

    async fn wait_for_fixture_peer(fixture: &Fixture, peer: &str) -> Result<bool, String> {
        let pid = match fs::read_to_string(fixture.file(&format!("{peer}-pid"))) {
            Ok(pid) => pid,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(format!("reading the {peer} fixture PID: {error}")),
        };
        let pid = pid
            .parse::<i32>()
            .ok()
            .filter(|&pid| pid > 0)
            .and_then(Pid::from_raw)
            .ok_or_else(|| format!("invalid {peer} fixture PID: {pid:?}"))?;
        let exited = fixture.file(&format!("{peer}-exited"));
        timeout(STEP, async {
            while !Path::new(&exited).exists() && test_kill_process(pid) != Err(Errno::SRCH) {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .map(|()| true)
        .map_err(|error| format!("waiting for {peer} fixture PID {pid:?} to exit: {error}"))
    }

    fn report_cleanup_error(detail: &str) {
        use std::io::Write as _;

        let _report = writeln!(io::stderr().lock(), "CLI fixture cleanup: {detail}");
    }

    fn read_worktree_before_mcp_shutdown(reader: &mut StdBufReader<UnixStream>) -> PathBuf {
        let mut worktree = None;
        let deadline = Instant::now() + STEP;
        loop {
            let line = read_stdout_frame(reader, deadline);
            let envelope: Value = serde_json::from_slice(&line).unwrap();
            assert!(
                Instant::now() < deadline,
                "bounded wait for MCP shutdown event"
            );
            let event = &envelope["event"];
            match event["type"].as_str().unwrap() {
                "worktree_created" => {
                    worktree = Some(PathBuf::from(event["path"].as_str().unwrap()));
                },
                "mcp_server_shutting_down" => break,
                _ => {},
            }
        }
        worktree.expect("managed worktree created before the drain")
    }

    fn read_stdout_frame(reader: &mut StdBufReader<UnixStream>, deadline: Instant) -> Vec<u8> {
        use std::io::BufRead as _;

        let mut frame = Vec::new();
        loop {
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .filter(|remaining| !remaining.is_zero())
                .expect("bounded wait for MCP shutdown event");
            reader.get_ref().set_read_timeout(Some(remaining)).unwrap();
            let buf = reader
                .fill_buf()
                .expect("bounded wait for MCP shutdown event");
            assert!(!buf.is_empty(), "early stdout EOF");
            let newline = buf.iter().position(|&byte| byte == b'\n');
            let used = newline.map_or(buf.len(), |index| index + 1);
            frame.extend_from_slice(&buf[..used]);
            reader.consume(used);
            if newline.is_some() {
                return frame;
            }
        }
    }

    fn fill_stdout(writer: &mut UnixStream) {
        use std::io::Write as _;

        writer.set_nonblocking(true).unwrap();
        loop {
            match writer.write(&[b' '; 8192]) {
                Ok(bytes) => assert!(bytes > 0),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) => panic!("could not fill stdout: {error}"),
            }
        }
        writer.set_nonblocking(false).unwrap();
    }

    const QUEUED_PAYLOAD_CANARY: &str = "orno-fixture-queued-request-canary-460f";
    const HELD_EXECUTOR: &str = r#"
import atexit, os, pathlib, time
root = pathlib.Path.cwd()
atexit.register((root / "held-exited").touch)
pid_marker = root / "held-pid.tmp"
pid_marker.write_text(str(os.getpid()))
pid_marker.replace(root / "held-pid")
(root / "held-entered").touch()
deadline = time.monotonic() + 30
while not (root / "held-stop").exists() and time.monotonic() < deadline:
    time.sleep(0.01)
"#;

    fn queued_drain_fixture() -> Fixture {
        let fixture = Fixture::from_source(
            r#"
import { file } from "orno";
import { payload, extra } from "./payload.js";
export { plan } from "./plan.js";
export async function run(ctx) {
    await ctx.cmd.failure();
    await ctx.agent.primary("spend");
    void ctx.cmd.held();
    // The child writes this on entry. The VM watchdog bounds the wait.
    for (;;) {
        try { file("held-entered"); break; } catch {}
    }
    void ctx.cmd.queued([payload]);
    if (extra) void ctx.cmd.queued(["extra"]);
    return "discarded on interruption";
}
"#,
        );
        let mut declaration = mcp_drain_plan(&fixture);
        declaration.as_object_mut().unwrap().remove("git");
        declaration["budget"]["max_cmd_calls"] = json!(8);
        declaration["commands"]["held"] = json!({
            "argv": ["python3", "-c", HELD_EXECUTOR]
        });
        declaration["commands"]["queued"] = json!({
            "argv": ["touch", fixture.file("queued-dispatched")]
        });
        write_mcp_drain_plan(&fixture, &declaration);
        write_queued_payload(&fixture, QUEUED_PAYLOAD_CANARY, false);
        fixture
    }

    fn write_queued_payload(fixture: &Fixture, payload: &str, extra: bool) {
        fs::write(
            fixture.file("payload.js"),
            format!(
                "export const payload = {}; export const extra = {extra};",
                json!(payload)
            ),
        )
        .unwrap();
    }

    fn nodes_for(events: &[Value], kind: &str) -> Vec<String> {
        events
            .iter()
            .map(|line| &line["event"])
            .filter(|event| event["type"] == kind)
            .map(|event| event["node_id"].as_str().unwrap().to_owned())
            .collect()
    }

    fn assert_held_call_cancelled(events: &[Value]) {
        let finished = events
            .iter()
            .map(|line| &line["event"])
            .find(|event| event["type"] == "node_finished" && event["node_id"] == "held#1")
            .expect("held call finished during cutoff");
        assert_eq!(finished["failure"]["kind"], "cancelled", "{finished:?}");
    }

    fn assert_queued_drain_pair<'a>(events: impl Iterator<Item = &'a Value>) {
        let lifecycle: Vec<_> = events
            .filter(|event| {
                matches!(
                    event["type"].as_str(),
                    Some("mcp_server_shutting_down" | "mcp_server_exited")
                )
            })
            .map(|event| {
                (
                    event["type"].as_str().unwrap(),
                    event["server"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            lifecycle,
            [
                ("mcp_server_shutting_down", "server"),
                ("mcp_server_exited", "server")
            ]
        );
    }

    fn assert_queued_lifecycle(events: &[Value]) {
        assert_queued_drain_pair(events.iter().map(|line| &line["event"]));
        assert!(event_types(events).ends_with(&[
            "mcp_server_shutting_down",
            "mcp_server_exited",
            "run_finished",
        ]));
    }

    #[tokio::test]
    async fn drain_interruption_replays_the_original_undispatched_queue() {
        let fixture = queued_drain_fixture();
        let tape = fixture.file("queued.ndjson");
        let live = interrupt_queued_drain(&fixture, &tape).await;
        let end = assert_interrupted(&live);
        assert_eq!(end["usage"]["total_tokens"], 7);
        assert_eq!(
            end["failed_nodes"],
            json!(["failure#1", "held#1", "<interrupted>"])
        );
        assert!(end.get("kept_worktrees").is_none());
        assert_queued_lifecycle(&live);

        assert_eq!(
            nodes_for(&live, "node_started"),
            ["failure#1", "primary#1", "held#1"]
        );
        assert_eq!(
            nodes_for(&live, "node_finished"),
            ["failure#1", "primary#1", "held#1"]
        );
        assert_held_call_cancelled(&live);
        assert!(!Path::new(&fixture.file("queued-dispatched")).exists());
        assert_queued_drain_replay(&fixture, &tape, &live, end).await;
        assert!(!Path::new(&fixture.file("queued-dispatched")).exists());
    }

    async fn interrupt_queued_drain(fixture: &Fixture, tape: &str) -> Vec<Value> {
        let mut run = Live::start(
            worker()
                .current_dir(fixture.dir.path())
                .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
                .env("ORNO_TEST_SCRIPTED_TAPE", fixture.file("replies.json"))
                .args([
                    "run",
                    &fixture.script(),
                    "--record",
                    tape,
                    "--max-parallel",
                    "1",
                ]),
        );
        let mut signal_sent = false;
        let attempt = catch_fixture_panic(async {
            run.through(|event| event["type"] == "mcp_server_shutting_down")
                .await;
            let (_, before_shutdown) = run.events.split_last().expect("shutdown event");
            assert_held_call_cancelled(before_shutdown);
            fixture_file(&fixture.file("held-entered")).await;
            fixture_file(&fixture.file("draining")).await;
            run.signal(Signal::TERM);
            signal_sent = true;
            run.diagnostic("SIGTERM received").await;
            fs::write(fixture.file("release"), "").unwrap();
            run.wait(143).await;
            assert_fixture_peer_exited(fixture, "mcp").await;
            assert_fixture_peer_exited(fixture, "held").await;
        })
        .await;
        if let Err(panic) = attempt {
            release_fixture_peer(fixture, "held-stop");
            reap_failed_mcp_run(&mut run.child, fixture, signal_sent).await;
            if let Err(error) = wait_for_fixture_peer(fixture, "held").await {
                report_cleanup_error(&error);
            }
            resume_unwind(panic);
        }
        run.events
    }

    fn assert_queued_tape_protection(tape: &str, entries: &[Value]) {
        assert!(
            !fs::read_to_string(tape)
                .unwrap()
                .contains(QUEUED_PAYLOAD_CANARY),
            "finalized tape exposes the queued request payload"
        );
        assert!(
            !entries.iter().any(|entry| {
                entry["type"] == "call"
                    && entry["node_id"] == "queued#1"
                    && (entry["result"].get("resolved").is_some()
                        || entry["result"].get("rejected").is_some())
            }),
            "finalized tape contains a settled reply for the undispatched queue"
        );
    }

    /// The stripped copy, refused for its shutdown positions, and its renumbered control.
    fn queued_call_block_tape(fixture: &Fixture, tape: &str) -> (String, String) {
        let mut entries = lines(tape);
        assert_eq!(marker(&entries)["stage"], "after_script");
        assert_eq!(marker(&entries)["run_started"], true);
        assert_queued_tape_protection(tape, &entries);
        let held = entries
            .iter()
            .find(|entry| entry["type"] == "call" && entry["node_id"] == "held#1")
            .expect("held call is recorded");
        assert_eq!(held["result"], "unsettled", "{held:?}");
        assert_queued_drain_pair(
            entries
                .iter()
                .filter(|entry| entry["type"] == "run_event" && entry["phase"] == "drain")
                .map(|entry| &entry["event"]),
        );
        for entry in &mut entries {
            if entry["type"] == "call" {
                assert!(
                    entry["order"]
                        .as_array()
                        .is_some_and(|order| !order.is_empty()),
                    "original call is missing ordered replay positions: {entry:?}"
                );
            }
            entry.as_object_mut().unwrap().remove("order");
        }
        let fallback = fixture.file("queued-call-block.ndjson");
        write_lines(&fallback, &entries);
        assert!(
            lines(&fallback)
                .iter()
                .all(|entry| entry.get("order").is_none())
        );
        let control = orderless_control(fixture, tape, "queued-call-block-control.ndjson");
        (fallback, control)
    }

    fn assert_chronology_miss(events: &[Value]) {
        assert!(event_types(events).contains(&"run_started"), "{events:?}");
        let end = terminal(events);
        assert_eq!(end["ok"], false, "{events:?}");
        let error = &end["error"];
        assert_eq!(error["kind"], "replay_miss", "{events:?}");
        assert_eq!(error["node_id"], "<run>", "{events:?}");
        assert_eq!(
            error["reason"], "the recording cannot establish the call order for queued replay",
            "{events:?}"
        );
        assert_eq!(end["usage"]["total_tokens"], 0, "{events:?}");
        assert!(
            end["failed_nodes"]
                .as_array()
                .is_none_or(|nodes| !nodes.iter().any(|n| n == "<interrupted>")),
            "{events:?}"
        );
    }

    async fn run_command_streams(command: &mut Command, code: i32) -> (Vec<Value>, String, String) {
        let output = timeout(STEP, command.output())
            .await
            .expect("bounded command")
            .unwrap();
        assert_eq!(output.status.code(), Some(code), "{output:?}");
        let stdout_text = String::from_utf8_lossy(&output.stdout).into_owned();
        let stderr_text = String::from_utf8_lossy(&output.stderr).into_owned();
        (stream(&output.stdout), stdout_text, stderr_text)
    }

    async fn assert_queued_drain_replay(
        fixture: &Fixture,
        tape: &str,
        live: &[Value],
        end: &Value,
    ) {
        let (stripped, fallback) = queued_call_block_tape(fixture, tape);
        assert_gap_refused(
            fixture,
            worker().args(["replay", &stripped]),
            &stripped,
            &[QUEUED_PAYLOAD_CANARY],
        )
        .await;
        let offline = replay(tape, 1).await;
        let replayed = assert_interrupted(&offline);
        assert_held_call_cancelled(&offline);
        assert_eq!(replayed["usage"], end["usage"]);
        assert_eq!(replayed["failed_nodes"], end["failed_nodes"]);
        assert!(replayed.get("kept_worktrees").is_none());
        assert_eq!(
            nodes_for(&offline, "node_started"),
            nodes_for(live, "node_started")
        );
        assert_eq!(
            nodes_for(&offline, "node_finished"),
            nodes_for(live, "node_finished")
        );
        assert_queued_lifecycle(&offline);
        // The stripped copy has two reply-bearing calls (failure#1 and primary#1), so chronology is ambiguous.
        assert_chronology_miss(&replay(&fallback, 1).await);

        for (payload, extra, node) in [
            ("changed", false, "queued#1"),
            (QUEUED_PAYLOAD_CANARY, true, "queued#2"),
        ] {
            write_queued_payload(fixture, payload, extra);
            let miss = run_command(
                worker().args(["replay", tape, "--script", &fixture.script()]),
                1,
            )
            .await;
            let error = &terminal(&miss)["error"];
            assert_eq!(error["kind"], "replay_miss", "{miss:?}");
            assert_eq!(error["node_id"], node, "{miss:?}");

            let stripped_miss = run_command(
                worker().args(["replay", &fallback, "--script", &fixture.script()]),
                1,
            )
            .await;
            assert_chronology_miss(&stripped_miss);
        }
    }

    fn reversed_queue_fixture(payload: &str) -> Fixture {
        let fixture = Fixture::from_source(
            r#"
import { payload, extra } from "./payload.js";
export { plan } from "./plan.js";
export async function run(ctx) {
    await ctx.cmd.failure();
    await ctx.agent.primary("spend");
    const slow = ctx.cmd.slow().then(() => {
        void ctx.cmd.held();
        if (payload !== null) void ctx.cmd.work([payload]);
    });
    const fast = ctx.cmd.fast().then(() => { void ctx.cmd.work(["fast"]); });
    await Promise.all([slow, fast]);
    if (extra) void ctx.cmd.work([payload]);
}
"#,
        );
        let mut declaration = mcp_drain_plan(&fixture);
        declaration.as_object_mut().unwrap().remove("git");
        declaration["budget"]["max_cmd_calls"] = json!(10);
        let executor = r#"
import atexit, os, pathlib, sys, time
peer = sys.argv[1]
pathlib.Path(peer + "-pid.tmp").write_text(str(os.getpid()))
pathlib.Path(peer + "-pid.tmp").replace(peer + "-pid")
atexit.register(pathlib.Path(peer + "-exited").touch)
with open("entries", "a") as entries:
    entries.write(peer + "\n")
pathlib.Path(peer + "-entered").touch()
deadline = time.monotonic() + 30
while not pathlib.Path(peer + "-stop").exists():
    if time.monotonic() >= deadline:
        sys.exit(1)
    time.sleep(0.005)
print(peer)
"#;
        for (command, peer) in [
            ("slow", "slow-gate"),
            ("fast", "fast-gate"),
            ("held", "held"),
            ("work", "work"),
        ] {
            let mut argv = vec!["python3", "-c", executor];
            if command != "work" {
                argv.push(peer);
            }
            declaration["commands"][command] = json!({"argv": argv});
        }
        write_mcp_drain_plan(&fixture, &declaration);
        write_reversed_payload(&fixture, Some(payload), false);
        fixture
    }

    fn write_reversed_payload(fixture: &Fixture, payload: Option<&str>, extra: bool) {
        fs::write(
            fixture.file("payload.js"),
            format!(
                "export const payload = {}; export const extra = {extra};",
                json!(payload)
            ),
        )
        .unwrap();
    }

    async fn record_reversed_queue(fixture: &Fixture, tape: &str) -> Vec<Value> {
        let mut run = Live::start(
            worker()
                .current_dir(fixture.dir.path())
                .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
                .env("ORNO_TEST_SCRIPTED_TAPE", fixture.file("replies.json"))
                .args([
                    "run",
                    &fixture.script(),
                    "--record",
                    tape,
                    "--max-parallel",
                    "2",
                ]),
        );
        let mut signal_sent = false;
        let attempt = catch_fixture_panic(async {
            fixture_file(&fixture.file("slow-gate-entered")).await;
            fixture_file(&fixture.file("fast-gate-entered")).await;
            fs::write(fixture.file("fast-gate-stop"), "").unwrap();
            run.through(|event| event["type"] == "node_finished" && event["node_id"] == "fast#1")
                .await;
            assert_eq!(run.events.last().unwrap()["event"]["ok"], true);
            fixture_file(&fixture.file("fast-entered")).await;
            fs::write(fixture.file("slow-gate-stop"), "").unwrap();
            run.through(|event| event["type"] == "mcp_server_shutting_down")
                .await;
            assert_reversed_cutoff(&run.events, "work#1");
            fixture_file(&fixture.file("draining")).await;
            run.signal(Signal::TERM);
            signal_sent = true;
            run.diagnostic("SIGTERM received").await;
            fs::write(fixture.file("release"), "").unwrap();
            run.wait(143).await;
            for peer in ["slow-gate", "fast-gate", "fast", "mcp"] {
                assert_fixture_peer_exited(fixture, peer).await;
            }
            wait_for_fixture_peer(fixture, "held").await.unwrap();
        })
        .await;
        if let Err(panic) = attempt {
            for peer in ["slow-gate", "fast-gate", "fast", "held", "slow"] {
                release_fixture_peer(fixture, &format!("{peer}-stop"));
            }
            reap_failed_mcp_run(&mut run.child, fixture, signal_sent).await;
            for peer in ["slow-gate", "fast-gate", "fast", "held", "slow"] {
                if let Err(error) = wait_for_fixture_peer(fixture, peer).await {
                    report_cleanup_error(&error);
                }
            }
            resume_unwind(panic);
        }
        run.events
    }

    fn assert_reversed_cutoff(events: &[Value], work: &str) {
        for kind in ["node_started", "node_finished"] {
            let mut actual = nodes_for(events, kind);
            actual.sort_unstable();
            assert_eq!(
                actual,
                ["failure#1", "fast#1", "held#1", "primary#1", "slow#1", work]
            );
        }
        assert_held_call_cancelled(events);
        let cutoff = events
            .iter()
            .map(|envelope| &envelope["event"])
            .find(|event| event["type"] == "node_finished" && event["node_id"] == work)
            .unwrap();
        assert_eq!(cutoff["failure"]["kind"], "cancelled");
    }

    fn gate_terminals(events: &[Value]) -> Vec<String> {
        nodes_for(events, "node_finished")
            .into_iter()
            .filter(|node| matches!(node.as_str(), "slow#1" | "fast#1"))
            .collect()
    }

    fn reversed_queue_call_blocks(fixture: &Fixture, tape: &str) -> (String, String) {
        let entries = lines(tape);
        assert_eq!(marker(&entries)["queued"].as_array().unwrap().len(), 1);
        let calls: Vec<_> = entries
            .iter()
            .filter(|line| line["type"] == "call")
            .collect();
        assert_eq!(calls.len(), 6);
        for (id, peer) in [("fast#1", "fast-gate"), ("slow#1", "slow-gate")] {
            let entry = calls.iter().find(|line| line["node_id"] == id).unwrap();
            assert_eq!(entry["result"]["resolved"]["stdout"], format!("{peer}\n"));
        }
        let work = calls
            .iter()
            .find(|line| line["node_id"] == "work#1")
            .unwrap();
        assert_eq!(work["result"], "unsettled");
        assert!(calls.iter().all(|line| line["node_id"] != "work#2"));
        let mut positions: Vec<_> = calls
            .iter()
            .flat_map(|line| line["order"].as_array().unwrap())
            .map(|position| position.as_u64().unwrap())
            .collect();
        positions.sort_unstable();
        assert_eq!(positions.first(), Some(&0));
        assert!(positions.iter().copied().eq(0..positions.len() as u64));
        queued_call_block_tape(fixture, tape)
    }

    #[tokio::test]
    async fn drain_interruption_replays_renumbered_queued_and_unsettled_calls() {
        for payload in ["slow", "fast"] {
            let fixture = reversed_queue_fixture(payload);
            let tape = fixture.file("reversed.ndjson");
            let live = record_reversed_queue(&fixture, &tape).await;
            let end = assert_interrupted(&live);
            assert_eq!(end["usage"]["total_tokens"], 7);
            assert_eq!(gate_terminals(&live), ["fast#1", "slow#1"]);
            assert_queued_lifecycle(&live);
            let witness = fs::read_to_string(fixture.file("entries")).unwrap();
            assert_eq!(witness.lines().filter(|peer| *peer == "fast").count(), 1);
            assert!(!witness.lines().any(|peer| peer == "slow"));
            let (stripped, blocks) = reversed_queue_call_blocks(&fixture, &tape);
            assert_gap_refused(
                &fixture,
                worker().args(["replay", &stripped]),
                &stripped,
                &[],
            )
            .await;
            let offline = replay(&tape, 1).await;
            assert!(event_types(&offline).contains(&"run_started"));
            assert_eq!(gate_terminals(&offline), ["fast#1", "slow#1"]);
            let replayed = assert_interrupted(&offline);
            assert_eq!(replayed["usage"], end["usage"]);
            assert!(replayed.get("kept_worktrees").is_none());
            assert_reversed_cutoff(&offline, "work#1");
            assert_queued_lifecycle(&offline);

            assert_chronology_miss(&replay(&blocks, 1).await);
            if payload == "slow" {
                assert_reversed_queue_misses(&fixture, &tape, &blocks).await;
            }
            assert_eq!(
                fs::read_to_string(fixture.file("entries")).unwrap(),
                witness
            );
        }
    }

    async fn assert_reversed_queue_misses(fixture: &Fixture, tape: &str, blocks: &str) {
        for (payload, extra, ordered_node) in [
            (Some("changed"), false, "work#2"),
            (None, false, "<run>"),
            (Some("slow"), true, "work#3"),
        ] {
            write_reversed_payload(fixture, payload, extra);
            let events = run_command(
                worker().args(["replay", tape, "--script", &fixture.script()]),
                1,
            )
            .await;
            assert!(event_types(&events).contains(&"run_started"), "{events:?}");
            let error = &terminal(&events)["error"];
            assert_eq!(error["kind"], "replay_miss", "{events:?}");
            assert_eq!(error["node_id"], ordered_node, "{events:?}");
            if ordered_node == "<run>" {
                assert_eq!(
                    error["reason"],
                    "run() finished before consuming the recorded calls"
                );
            }

            let stripped = run_command(
                worker().args(["replay", blocks, "--script", &fixture.script()]),
                1,
            )
            .await;
            assert_chronology_miss(&stripped);
        }
    }

    #[tokio::test]
    async fn interrupted_drain_after_budget_breach_replays_the_committed_outcome() {
        let fixture = mcp_drain_fixture(Some(6));
        let tape = fixture.file("budget-drain.ndjson");
        let mut run = Live::start(
            worker()
                .current_dir(fixture.dir.path())
                .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
                .env("ORNO_TEST_SCRIPTED_TAPE", fixture.file("replies.json"))
                .args(["run", &fixture.script(), "--record", &tape]),
        );
        run.through(|event| event["type"] == "mcp_server_shutting_down")
            .await;
        fixture_file(&fixture.file("draining")).await;
        run.signal(Signal::TERM);
        run.diagnostic("SIGTERM received").await;
        fs::write(fixture.file("release"), "").unwrap();
        let live = run.exit(143).await;
        let end = assert_interrupted(&live);
        assert_eq!(end["usage"]["total_tokens"], 7);
        let mut entries = lines(&tape);
        assert_eq!(marker(&entries)["stage"], "during_script");
        assert!(
            entries
                .iter()
                .any(|line| line["result"]["budget_exceeded"]["budget_kind"] == "tokens")
        );

        let unmarked = fixture.file("unmarked-budget.ndjson");
        let control: Vec<_> = entries
            .iter()
            .filter(|line| line["type"] != "interrupted")
            .cloned()
            .collect();
        write_lines(&unmarked, &control);
        assert_eq!(
            terminal(&replay(&unmarked, 1).await)["error"]["kind"],
            "budget_exceeded"
        );

        let fallback = fixture.file("fallback-budget.ndjson");
        for entry in &mut entries {
            entry.as_object_mut().unwrap().remove("order");
        }
        write_lines(&fallback, &entries);
        assert_gap_refused(
            &fixture,
            worker().args(["replay", &fallback]),
            &fallback,
            &[],
        )
        .await;
        let renumbered = orderless_control(&fixture, &tape, "fallback-budget-control.ndjson");
        for recording in [&tape, &renumbered] {
            let offline = replay(recording, 1).await;
            let replayed = assert_interrupted(&offline);
            assert_eq!(replayed["usage"], end["usage"]);
            assert_eq!(replayed["failed_nodes"], end["failed_nodes"]);
            assert!(event_types(&offline).ends_with(&[
                "mcp_server_shutting_down",
                "mcp_server_exited",
                "run_finished",
            ]));
        }
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "one fixture verifies parallel completion, strict replay and live resume"
    )]
    async fn interrupted_parallel_budget_breach_preserves_recorded_settlement() {
        let fixture = Fixture::from_source(
            r#"
import { prompt } from "./payload.js";
export { plan } from "./plan.js";
export async function run(ctx) {
    const first = ctx.agent.first(prompt);
    const second = ctx.agent.second("second prompt").then(result => {
        console.info("second-reply-settled");
        return result;
    });
    return await Promise.all([first, second]);
}
"#,
        );
        let _provider = start_provider(&fixture, "first", Some(6)).await;
        let tape = fixture.file("parallel-budget.ndjson");
        let mut run = Live::start(worker().env("OPENAI_API_KEY", "fixture-key").args([
            "run",
            &fixture.script(),
            "--record",
            &tape,
        ]));
        fixture_file(&fixture.file("first.requests")).await;
        run.diagnostic("second-reply-settled").await;
        fs::write(fixture.file("hold"), "").unwrap();
        run.through(|event| event["type"] == "mcp_server_shutting_down")
            .await;
        fixture_file(&fixture.file("draining")).await;
        run.signal(Signal::TERM);
        run.diagnostic("SIGTERM received").await;
        fs::write(fixture.file("release"), "").unwrap();
        let live = run.exit(143).await;
        let end = assert_interrupted(&live);
        assert_eq!(end["usage"]["total_tokens"], 8);
        let node_order = |kind: &str| {
            live.iter()
                .map(|line| &line["event"])
                .filter(|event| event["type"] == kind)
                .map(|event| event["node_id"].as_str().unwrap())
                .collect::<Vec<_>>()
        };
        assert_eq!(node_order("node_started"), ["first#1", "second#1"]);
        assert_eq!(node_order("node_finished"), ["second#1", "first#1"]);

        let entries = lines(&tape);
        assert_eq!(marker(&entries)["stage"], "during_script");
        let recorded = |id: &str| entries.iter().find(|line| line["node_id"] == id).unwrap();
        assert_eq!(
            recorded("first#1")["result"]["budget_exceeded"]["budget_kind"],
            "tokens"
        );
        assert!(recorded("second#1")["result"].get("resolved").is_some());

        let unmarked = fixture.file("unmarked-parallel-budget.ndjson");
        write_lines(
            &unmarked,
            &entries
                .iter()
                .filter(|line| line["type"] != "interrupted")
                .cloned()
                .collect::<Vec<_>>(),
        );
        let budget_failure = replay(&unmarked, 1).await;
        assert_eq!(
            terminal(&budget_failure)["error"]["kind"],
            "budget_exceeded"
        );
        assert_eq!(terminal(&budget_failure)["usage"], end["usage"]);

        let fallback = strip_order_lines(&fixture, &tape, "fallback-parallel-budget.ndjson");
        assert_gap_refused(
            &fixture,
            worker().args(["replay", &fallback]),
            &fallback,
            &[],
        )
        .await;
        let control = orderless_control(&fixture, &tape, "fallback-parallel-budget-control.ndjson");
        for recording in [&tape, &control] {
            let offline = replay(recording, 1).await;
            assert_eq!(assert_interrupted(&offline)["usage"], end["usage"]);
            assert_eq!(terminal(&offline)["failed_nodes"], end["failed_nodes"]);
        }

        fs::write(fixture.file("tokens"), "1").unwrap();
        let resumed = run_command(
            worker().env("OPENAI_API_KEY", "fixture-key").args([
                "run",
                &fixture.script(),
                "--resume",
                &tape,
            ]),
            0,
        )
        .await;
        assert_eq!(terminal(&resumed)["ok"], true);
        assert_eq!(terminal(&resumed)["usage"]["total_tokens"], 4);

        fs::write(
            fixture.file("payload.js"),
            "export const prompt = 'altered prompt';",
        )
        .unwrap();
        for recording in [&tape, &control] {
            let miss = run_command(
                worker().args(["replay", recording, "--script", &fixture.script()]),
                1,
            )
            .await;
            assert_eq!(terminal(&miss)["error"]["kind"], "replay_miss");
        }
    }

    fn git_path_with_cleanup_gate(fixture: &Fixture) -> std::ffi::OsString {
        use std::os::unix::fs::PermissionsExt as _;

        let shim_dir = fixture.dir.path().join("shim");
        fs::create_dir(&shim_dir).unwrap();
        let git = shim_dir.join("git");
        fs::write(
            &git,
            r#"#!/bin/sh
case " $* " in
    *" worktree remove --force "*)
        fixture_dir=$(dirname "$0")/..
        touch "$fixture_dir/cleanup"
        tries=0
        until test -e "$fixture_dir/cleanup-release"; do
            test "$tries" -lt 600 || exit 1
            tries=$((tries + 1))
            sleep 0.01
        done
        ;;
esac
export PATH="${PATH#*:}"
exec git "$@"
"#,
        )
        .unwrap();
        fs::set_permissions(&git, fs::Permissions::from_mode(0o755)).unwrap();
        let original_path = std::env::var_os("PATH").unwrap();
        std::env::join_paths(std::iter::once(shim_dir).chain(std::env::split_paths(&original_path)))
            .unwrap()
    }

    #[tokio::test]
    async fn late_signal_during_committed_cleanup_preserves_success() {
        let fixture = mcp_drain_fixture(None);
        let tape = fixture.file("late-signal.ndjson");
        let path = git_path_with_cleanup_gate(&fixture);
        let mut run = Live::start(
            worker()
                .current_dir(fixture.dir.path())
                .env("PATH", path)
                .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
                .env("ORNO_TEST_SCRIPTED_TAPE", fixture.file("replies.json"))
                .args(["run", &fixture.script(), "--record", &tape]),
        );
        run.through(|event| event["type"] == "mcp_server_shutting_down")
            .await;
        fixture_file(&fixture.file("draining")).await;
        fs::write(fixture.file("release"), "").unwrap();
        run.through(|event| event["type"] == "mcp_server_exited")
            .await;
        fixture_file(&fixture.file("cleanup")).await;
        let worktree = run
            .events
            .iter()
            .find(|line| line["event"]["type"] == "worktree_created")
            .unwrap();
        let worktree = PathBuf::from(worktree["event"]["path"].as_str().unwrap());
        assert!(worktree.is_dir());
        run.signal(Signal::TERM);
        run.diagnostic("SIGTERM received").await;
        fs::write(fixture.file("cleanup-release"), "").unwrap();

        let live = run.exit(0).await;
        let end = terminal(&live);
        assert_eq!(end["ok"], true);
        assert!(!worktree.exists());
        assert!(end["kept_worktrees"].as_array().is_none_or(Vec::is_empty));
        assert!(
            lines(&tape)
                .iter()
                .all(|line| line["type"] != "interrupted")
        );
        let offline = replay(&tape, 0).await;
        assert_eq!(terminal(&offline)["ok"], true);
        assert_eq!(terminal(&offline)["usage"], end["usage"]);
    }

    fn strip_order_lines(fixture: &Fixture, tape: &str, name: &str) -> String {
        let mut entries = lines(tape);
        for entry in &mut entries {
            entry.as_object_mut().unwrap().remove("order");
        }
        let path = fixture.file(name);
        write_lines(&path, &entries);
        path
    }

    fn is_drain(entry: &Value) -> bool {
        entry["type"] == "run_event" && entry["phase"] == "drain"
    }

    /// A stripped tape keeps call-block semantics only while it holds no shutdown event.
    fn assert_no_drain(entries: &[Value]) {
        assert!(
            !entries.iter().any(is_drain),
            "stripped fixture holds a shutdown event"
        );
    }

    /// The stripped tape with its shutdown events renumbered `0..n` in file order,
    /// so it differs from the refused copy only in what the gap rule needs.
    fn orderless_control(fixture: &Fixture, tape: &str, name: &str) -> String {
        let source = lines(tape);
        let smallest = source
            .iter()
            .filter(|entry| is_drain(entry))
            .map(|entry| entry["position"].as_u64().expect("recorded drain position"))
            .min()
            .expect("the control needs a shutdown event");
        assert!(smallest > 0, "a shutdown event at 0 needs no control");
        let path = strip_order_lines(fixture, tape, name);
        let mut entries = lines(&path);
        for (next, entry) in entries
            .iter_mut()
            .filter(|entry| is_drain(entry))
            .enumerate()
        {
            entry["position"] = json!(next);
        }
        write_lines(&path, &entries);
        path
    }

    /// Every file under the fixture with its size: what a refused replay must leave alone.
    fn effects(fixture: &Fixture) -> Vec<(PathBuf, u64)> {
        let mut found = Vec::new();
        let mut pending = vec![fixture.dir.path().to_path_buf()];
        while let Some(dir) = pending.pop() {
            for entry in fs::read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                let meta = fs::symlink_metadata(&path).unwrap();
                if meta.is_dir() {
                    pending.push(path);
                } else {
                    found.push((path, meta.len()));
                }
            }
        }
        found.sort();
        found
    }

    /// Strict replay refuses the stripped tape's gap before any output or effect.
    async fn assert_gap_refused(
        fixture: &Fixture,
        command: &mut Command,
        stripped: &str,
        canaries: &[&str],
    ) {
        let names: Vec<String> = lines(stripped)
            .iter()
            .filter_map(|entry| {
                entry["node_id"]
                    .as_str()
                    .or_else(|| entry["event"]["server"].as_str())
                    .map(str::to_owned)
            })
            .collect();
        let before = effects(fixture);
        let output = timeout(STEP, command.output())
            .await
            .expect("bounded command")
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        let refusal: Vec<_> = stderr
            .lines()
            .filter(|line| line.contains("position 0 is missing"))
            .collect();
        assert!(!refusal.is_empty(), "{stderr}");
        for line in &refusal {
            for name in &names {
                assert!(!line.contains(name.as_str()), "{line}");
            }
        }
        for canary in canaries {
            assert!(!stderr.contains(canary), "stderr exposed canary");
        }
        assert_eq!(effects(fixture), before);
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "covers equal, distinct, and multi-queue reversed settled-promise ownership"
    )]
    async fn drain_interruption_preserves_settled_promise_ownership_and_rejects_stripped_order() {
        let gated_executor = r#"
import atexit, os, pathlib, sys, time
peer = sys.argv[1]
pathlib.Path(peer + "-pid.tmp").write_text(str(os.getpid()))
pathlib.Path(peer + "-pid.tmp").replace(peer + "-pid")
atexit.register(pathlib.Path(peer + "-exited").touch)
with open("entries", "a") as entries:
    entries.write(peer + "\n")
pathlib.Path(peer + "-entered").touch()
deadline = time.monotonic() + 30
while not pathlib.Path(peer + "-stop").exists():
    if time.monotonic() >= deadline:
        sys.exit(1)
    time.sleep(0.005)
print(peer)
"#;
        let instant_executor = r#"
import sys
arg = sys.argv[1]
with open("entries", "a") as entries:
    entries.write(arg + "\n")
print(arg)
"#;
        for (case_name, fast_arg, slow_args) in [
            ("equal", "same", vec!["same"]),
            ("distinct", "fast-work", vec!["slow-work"]),
            ("multi-queue", "same", vec!["same", "queued-second"]),
        ] {
            let fixture = Fixture::from_source(
                &r#"
import { file } from "orno";
import { slowArgs, extra } from "./payload.js";
export { plan } from "./plan.js";
export async function run(ctx) {
    await ctx.agent.primary("spend");
    const slow = ctx.cmd.slow().then(() => {
        void ctx.cmd.held_a();
        void ctx.cmd.held_b();
        for (;;) {
            try { file("held-a-entered"); file("held-b-entered"); break; } catch {}
        }
        for (const arg of slowArgs) {
            void ctx.cmd.work([arg]);
        }
        if (extra) void ctx.cmd.work(["extra-work"]);
    });
    const fast = ctx.cmd.fast().then(async () => {
        const res = await ctx.cmd.work([__FAST_ARG__]);
        if (!res.ok) throw new Error("work failed");
        await ctx.cmd.followup();
    });
    await Promise.all([slow, fast]);
    return "discarded";
}
"#
                .replace("__FAST_ARG__", &json!(fast_arg).to_string()),
            );
            let mut declaration = mcp_drain_plan(&fixture);
            declaration.as_object_mut().unwrap().remove("git");
            declaration["budget"]["max_cmd_calls"] = json!(12);
            declaration["budget"]["timeout_secs"] = json!(30);
            for (cmd, peer) in [
                ("slow", "slow-gate"),
                ("fast", "fast-gate"),
                ("held_a", "held-a"),
                ("held_b", "held-b"),
            ] {
                declaration["commands"][cmd] =
                    json!({"argv": ["python3", "-c", gated_executor, peer]});
            }
            declaration["commands"]["work"] = json!({"argv": ["python3", "-c", instant_executor]});
            declaration["commands"]["followup"] =
                json!({"argv": ["python3", "-c", instant_executor, "followup"]});
            write_mcp_drain_plan(&fixture, &declaration);
            fs::write(
                fixture.file("payload.js"),
                format!(
                    "export const slowArgs = {}; export const extra = false;",
                    json!(slow_args)
                ),
            )
            .unwrap();

            let tape = fixture.file(&format!("{case_name}.ndjson"));
            let mut run = Live::start(
                worker()
                    .current_dir(fixture.dir.path())
                    .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
                    .env("ORNO_TEST_SCRIPTED_TAPE", fixture.file("replies.json"))
                    .args([
                        "run",
                        &fixture.script(),
                        "--record",
                        &tape,
                        "--max-parallel",
                        "2",
                    ]),
            );
            let mut signal_sent = false;
            let attempt = catch_fixture_panic(async {
                fixture_file(&fixture.file("slow-gate-entered")).await;
                fixture_file(&fixture.file("fast-gate-entered")).await;
                fs::write(fixture.file("fast-gate-stop"), "").unwrap();
                run.through(|e| e["type"] == "node_finished" && e["node_id"] == "followup#1")
                    .await;
                fs::write(fixture.file("slow-gate-stop"), "").unwrap();
                run.through(|e| e["type"] == "mcp_server_shutting_down")
                    .await;
                fixture_file(&fixture.file("draining")).await;
                run.signal(Signal::TERM);
                signal_sent = true;
                run.diagnostic("SIGTERM received").await;
                fs::write(fixture.file("release"), "").unwrap();
                run.wait(143).await;
                for peer in ["slow-gate", "fast-gate", "mcp"] {
                    assert_fixture_peer_exited(&fixture, peer).await;
                }
                for peer in ["held-a", "held-b"] {
                    wait_for_fixture_peer(&fixture, peer).await.unwrap();
                }
            })
            .await;
            if let Err(panic) = attempt {
                for peer in ["slow-gate", "fast-gate", "held-a", "held-b"] {
                    release_fixture_peer(&fixture, &format!("{peer}-stop"));
                }
                reap_failed_mcp_run(&mut run.child, &fixture, signal_sent).await;
                for peer in ["slow-gate", "fast-gate", "held-a", "held-b"] {
                    if let Err(error) = wait_for_fixture_peer(&fixture, peer).await {
                        report_cleanup_error(&error);
                    }
                }
                resume_unwind(panic);
            }
            let live = run.events;
            let end = assert_interrupted(&live);
            assert_eq!(end["usage"]["total_tokens"], 7);
            assert_eq!(gate_terminals(&live), ["fast#1", "slow#1"]);
            assert_queued_lifecycle(&live);

            let tape_entries = lines(&tape);
            assert_eq!(marker(&tape_entries)["stage"], "after_script");
            assert_eq!(marker(&tape_entries)["run_started"], true);
            assert_eq!(
                marker(&tape_entries)["queued"].as_array().unwrap().len(),
                slow_args.len()
            );
            let witness = fs::read_to_string(fixture.file("entries")).unwrap();
            assert_eq!(witness.lines().filter(|l| *l == fast_arg).count(), 1);
            assert_eq!(witness.lines().filter(|l| *l == "followup").count(), 1);
            if slow_args[0] != fast_arg {
                assert!(!witness.lines().any(|l| l == slow_args[0]));
            }

            // Full-order replay reaches followup#1 and never replies to or starts the queued work.
            let offline = replay(&tape, 1).await;
            let replayed = assert_interrupted(&offline);
            assert_eq!(replayed["usage"], end["usage"]);
            assert_eq!(replayed["failed_nodes"], end["failed_nodes"]);
            assert!(replayed.get("kept_worktrees").is_none());
            assert_eq!(gate_terminals(&offline), ["fast#1", "slow#1"]);
            assert!(nodes_for(&offline, "node_finished").contains(&"followup#1".to_owned()));
            assert!(!nodes_for(&offline, "node_started").contains(&"work#2".to_owned()));
            assert_queued_lifecycle(&offline);

            // The stripped copy is refused at load, well before the 30s deadline.
            let stripped =
                strip_order_lines(&fixture, &tape, &format!("{case_name}-stripped.ndjson"));
            let start = Instant::now();
            assert_gap_refused(
                &fixture,
                worker().args(["replay", &stripped]),
                &stripped,
                &[],
            )
            .await;
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "stripped multi-reply tape must fail at load, not deadline"
            );
            // Its renumbered control must still miss on chronology.
            let control =
                orderless_control(&fixture, &tape, &format!("{case_name}-control.ndjson"));
            let start = Instant::now();
            let stripped_events = replay(&control, 1).await;
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "renumbered multi-reply control must fail at classification, not deadline"
            );
            assert_chronology_miss(&stripped_events);
            assert!(
                !nodes_for(&stripped_events, "node_started").contains(&"followup#1".to_owned())
            );

            // Focused negative controls on full chronology for equal case.
            if case_name == "equal" {
                for (args, extra, want_node, want_reason) in [
                    (
                        vec!["changed-slow"],
                        false,
                        "work#2",
                        "its request differs from the recorded one",
                    ),
                    (
                        vec![],
                        false,
                        "<run>",
                        "run() finished before consuming the recorded calls",
                    ),
                    (
                        vec!["same"],
                        true,
                        "work#3",
                        "the recording has no such call",
                    ),
                ] {
                    fs::write(
                        fixture.file("payload.js"),
                        format!(
                            "export const slowArgs = {}; export const extra = {extra};",
                            json!(args)
                        ),
                    )
                    .unwrap();
                    let miss = run_command(
                        worker().args(["replay", &tape, "--script", &fixture.script()]),
                        1,
                    )
                    .await;
                    let error = &terminal(&miss)["error"];
                    assert_eq!(error["kind"], "replay_miss", "{miss:?}");
                    assert_eq!(error["node_id"], want_node, "{miss:?}");
                    assert_eq!(error["reason"], want_reason, "{miss:?}");
                }
            }
            assert_eq!(
                fs::read_to_string(fixture.file("entries")).unwrap(),
                witness
            );
        }
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "verifies ordered and single-reply orderless FIFO swap, missing, extra, duplicates, and call limits"
    )]
    async fn drain_interruption_enforces_exact_fifo_for_swapped_queued_requests() {
        for (case_name, left_orig, right_orig) in
            [("distinct", "left", "right"), ("equal", "dup", "dup")]
        {
            let fixture = Fixture::from_source(
                r#"
import { file } from "orno";
import { argsList } from "./payload.js";
export { plan } from "./plan.js";
export async function run(ctx) {
    await ctx.agent.primary("spend");
    void ctx.cmd.held();
    for (;;) {
        try { file("held-entered"); break; } catch {}
    }
    for (const item of argsList) {
        void ctx.cmd.work([item]);
    }
    return "discarded";
}
"#,
            );
            let mut declaration = mcp_drain_plan(&fixture);
            declaration.as_object_mut().unwrap().remove("git");
            declaration["budget"]["max_cmd_calls"] = json!(10);
            declaration["commands"]["held"] = json!({"argv": ["python3", "-c", HELD_EXECUTOR]});
            declaration["commands"]["work"] =
                json!({"argv": ["touch", fixture.file("work-dispatched")]});
            write_mcp_drain_plan(&fixture, &declaration);
            fs::write(
                fixture.file("payload.js"),
                format!(
                    "export const argsList = {};",
                    json!([left_orig, right_orig])
                ),
            )
            .unwrap();

            let tape = fixture.file(&format!("fifo-{case_name}.ndjson"));
            let live = interrupt_queued_drain(&fixture, &tape).await;
            let end = assert_interrupted(&live);
            assert_eq!(end["usage"]["total_tokens"], 7);
            assert_eq!(end["failed_nodes"], json!(["held#1", "<interrupted>"]));
            assert!(!Path::new(&fixture.file("work-dispatched")).exists());

            let tape_entries = lines(&tape);
            assert_eq!(marker(&tape_entries)["stage"], "after_script");
            assert_eq!(marker(&tape_entries)["run_started"], true);
            assert_eq!(marker(&tape_entries)["queued"].as_array().unwrap().len(), 2);

            // Only one reply-bearing call (primary#1) precedes held#1 (unsettled): orderless is unambiguous.
            let stripped = strip_order_lines(
                &fixture,
                &tape,
                &format!("fifo-{case_name}-stripped.ndjson"),
            );
            assert_gap_refused(
                &fixture,
                worker().args(["replay", &stripped]),
                &stripped,
                &[],
            )
            .await;
            let orderless = orderless_control(
                &fixture,
                &tape,
                &format!("fifo-{case_name}-orderless.ndjson"),
            );
            for recording in [&tape, &orderless] {
                let offline = replay(recording, 1).await;
                let replayed = assert_interrupted(&offline);
                assert_eq!(replayed["usage"], end["usage"]);
                assert_eq!(replayed["failed_nodes"], end["failed_nodes"]);
                assert!(replayed.get("kept_worktrees").is_none());
                assert_eq!(nodes_for(&offline, "node_started"), ["primary#1", "held#1"]);
                assert_eq!(
                    nodes_for(&offline, "node_finished"),
                    ["primary#1", "held#1"]
                );
                assert_queued_lifecycle(&offline);
            }

            if case_name == "distinct" {
                // Swap [left, right] -> [right, left]: both ordered and orderless MUST reject at work#1!
                for (items, want_node, want_reason) in [
                    (
                        vec!["right", "left"],
                        "work#1",
                        "its request differs from the recorded one",
                    ),
                    (
                        vec!["left", "changed"],
                        "work#2",
                        "its request differs from the recorded one",
                    ),
                    (
                        vec!["left"],
                        "<run>",
                        "run() finished before consuming the recorded calls",
                    ),
                    (
                        vec!["left", "right", "left"],
                        "work#3",
                        "the recording has no such call",
                    ),
                ] {
                    fs::write(
                        fixture.file("payload.js"),
                        format!("export const argsList = {};", json!(items)),
                    )
                    .unwrap();
                    for recording in [&tape, &orderless] {
                        let miss = run_command(
                            worker().args(["replay", recording, "--script", &fixture.script()]),
                            1,
                        )
                        .await;
                        let error = &terminal(&miss)["error"];
                        assert_eq!(error["kind"], "replay_miss", "{recording}: {miss:?}");
                        assert_eq!(error["node_id"], want_node, "{recording}: {miss:?}");
                        assert_eq!(error["reason"], want_reason, "{recording}: {miss:?}");
                    }
                }

                // Queue-limit match vs mismatch: max_cmd_calls = 2 blocks work#2 (held#1=1, work#1=2, work#2=3).
                declaration["budget"]["max_cmd_calls"] = json!(2);
                write_mcp_drain_plan(&fixture, &declaration);
                fs::write(
                    fixture.file("payload.js"),
                    format!("export const argsList = {};", json!(["left", "right"])),
                )
                .unwrap();
                for recording in [&tape, &orderless] {
                    let cap = run_command(
                        worker().args(["replay", recording, "--script", &fixture.script()]),
                        1,
                    )
                    .await;
                    let error = &terminal(&cap)["error"];
                    assert_eq!(error["kind"], "budget_exceeded", "{recording}: {cap:?}");
                    assert_eq!(error["budget_kind"], "cmd_calls", "{recording}: {cap:?}");
                }
                fs::write(
                    fixture.file("payload.js"),
                    format!("export const argsList = {};", json!(["left", "changed"])),
                )
                .unwrap();
                for recording in [&tape, &orderless] {
                    let miss = run_command(
                        worker().args(["replay", recording, "--script", &fixture.script()]),
                        1,
                    )
                    .await;
                    let error = &terminal(&miss)["error"];
                    assert_eq!(error["kind"], "replay_miss", "{recording}: {miss:?}");
                    assert_eq!(error["node_id"], "work#2", "{recording}: {miss:?}");
                    assert_eq!(
                        error["reason"], "its request differs from the recorded one",
                        "{recording}: {miss:?}"
                    );
                }
            } else {
                // Equal entries ["dup", "dup"]: each consumed once -> missing 2nd or extra 3rd misses.
                for (items, want_node, want_reason) in [
                    (
                        vec!["dup"],
                        "<run>",
                        "run() finished before consuming the recorded calls",
                    ),
                    (
                        vec!["dup", "dup", "dup"],
                        "work#3",
                        "the recording has no such call",
                    ),
                ] {
                    fs::write(
                        fixture.file("payload.js"),
                        format!("export const argsList = {};", json!(items)),
                    )
                    .unwrap();
                    for recording in [&tape, &orderless] {
                        let miss = run_command(
                            worker().args(["replay", recording, "--script", &fixture.script()]),
                            1,
                        )
                        .await;
                        let error = &terminal(&miss)["error"];
                        assert_eq!(error["kind"], "replay_miss", "{recording}: {miss:?}");
                        assert_eq!(error["node_id"], want_node, "{recording}: {miss:?}");
                        assert_eq!(error["reason"], want_reason, "{recording}: {miss:?}");
                    }
                }
            }
            assert!(!Path::new(&fixture.file("work-dispatched")).exists());
        }
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "covers two-gate and single-reply masked queued refusals, drifted IDs, ordinary control, and verbose tracing"
    )]
    async fn drain_interruption_preserves_masked_queued_refusal_without_secret() {
        const SECRET_CANARY: &str = "orno_canary_tok_9b4e2f";
        let canary_cmd = format!("cmd_{SECRET_CANARY}");
        let gated_executor = r#"
import atexit, os, pathlib, sys, time
peer = sys.argv[1]
pathlib.Path(peer + "-pid.tmp").write_text(str(os.getpid()))
pathlib.Path(peer + "-pid.tmp").replace(peer + "-pid")
atexit.register(pathlib.Path(peer + "-exited").touch)
pathlib.Path(peer + "-entered").touch()
deadline = time.monotonic() + 30
while not pathlib.Path(peer + "-stop").exists():
    if time.monotonic() >= deadline:
        sys.exit(1)
    time.sleep(0.005)
print(peer)
"#;

        // Part A: Two-gate reversed completion with queued canary refusal.
        {
            let fixture = Fixture::from_source(
                &r#"
import { file } from "orno";
import { arg } from "./payload.js";
export const secrets = ["CANARY_SECRET"];
export { plan } from "./plan.js";
export async function run(ctx) {
    const slow = ctx.cmd.slow().then(() => {
        void ctx.cmd.held_a();
        void ctx.cmd.held_b();
        for (;;) {
            try { file("held-a-entered"); file("held-b-entered"); break; } catch {}
        }
        void ctx.cmd["__CANARY_CMD__"]([arg]);
    });
    const fast = ctx.cmd.fast().then(async () => {
        await ctx.agent.primary("spend");
    });
    await Promise.all([slow, fast]);
    return "discarded";
}
"#
                .replace("__CANARY_CMD__", &canary_cmd),
            );
            let mut declaration = mcp_drain_plan(&fixture);
            declaration.as_object_mut().unwrap().remove("git");
            declaration["budget"]["max_cmd_calls"] = json!(10);
            for (cmd, peer) in [
                ("slow", "slow-gate"),
                ("fast", "fast-gate"),
                ("held_a", "held-a"),
                ("held_b", "held-b"),
            ] {
                declaration["commands"][cmd] =
                    json!({"argv": ["python3", "-c", gated_executor, peer]});
            }
            declaration["commands"][&canary_cmd] =
                json!({"argv": ["touch", fixture.file("canary-dispatched")]});
            write_mcp_drain_plan(&fixture, &declaration);
            fs::write(fixture.file("payload.js"), "export const arg = 'orig';").unwrap();

            let tape = fixture.file("canary-two-gate.ndjson");
            let mut run = Live::start(
                worker()
                    .current_dir(fixture.dir.path())
                    .env("CANARY_SECRET", SECRET_CANARY)
                    .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
                    .env("ORNO_TEST_SCRIPTED_TAPE", fixture.file("replies.json"))
                    .args([
                        "run",
                        &fixture.script(),
                        "--record",
                        &tape,
                        "--max-parallel",
                        "2",
                    ]),
            );
            let mut signal_sent = false;
            let attempt = catch_fixture_panic(async {
                fixture_file(&fixture.file("slow-gate-entered")).await;
                fixture_file(&fixture.file("fast-gate-entered")).await;
                fs::write(fixture.file("fast-gate-stop"), "").unwrap();
                run.through(|e| e["type"] == "node_finished" && e["node_id"] == "primary#1")
                    .await;
                fs::write(fixture.file("slow-gate-stop"), "").unwrap();
                run.through(|e| e["type"] == "mcp_server_shutting_down")
                    .await;
                fixture_file(&fixture.file("draining")).await;
                run.signal(Signal::TERM);
                signal_sent = true;
                run.diagnostic("SIGTERM received").await;
                fs::write(fixture.file("release"), "").unwrap();
                run.wait(143).await;
                for peer in ["slow-gate", "fast-gate", "mcp"] {
                    assert_fixture_peer_exited(&fixture, peer).await;
                }
                for peer in ["held-a", "held-b"] {
                    wait_for_fixture_peer(&fixture, peer).await.unwrap();
                }
            })
            .await;
            if let Err(panic) = attempt {
                for peer in ["slow-gate", "fast-gate", "held-a", "held-b"] {
                    release_fixture_peer(&fixture, &format!("{peer}-stop"));
                }
                reap_failed_mcp_run(&mut run.child, &fixture, signal_sent).await;
                for peer in ["slow-gate", "fast-gate", "held-a", "held-b"] {
                    if let Err(error) = wait_for_fixture_peer(&fixture, peer).await {
                        report_cleanup_error(&error);
                    }
                }
                resume_unwind(panic);
            }
            let live = run.events;
            let end = assert_interrupted(&live);
            assert_eq!(end["usage"]["total_tokens"], 7);
            assert!(!Path::new(&fixture.file("canary-dispatched")).exists());

            let tape_text = fs::read_to_string(&tape).unwrap();
            assert!(!tape_text.contains(SECRET_CANARY), "tape exposed canary");
            let tape_entries = lines(&tape);
            assert_eq!(marker(&tape_entries)["queued"].as_array().unwrap().len(), 1);
            assert!(!tape_entries.iter().any(|e| {
                e["type"] == "call"
                    && e["node_id"]
                        .as_str()
                        .is_some_and(|id| id.contains(SECRET_CANARY))
            }));

            // Ordered replay WITHOUT CANARY_SECRET and WITH verbose tracing must succeed cleanly.
            let (offline, stdout, stderr) = run_command_streams(
                worker()
                    .env_remove("CANARY_SECRET")
                    .env("RUST_LOG", "debug")
                    .args(["replay", &tape, "--script", &fixture.script()]),
                1,
            )
            .await;
            let replayed = assert_interrupted(&offline);
            assert_eq!(replayed["usage"], end["usage"]);
            assert!(
                !stdout.contains(SECRET_CANARY),
                "stdout exposed canary: {stdout}"
            );
            assert!(
                !stderr.contains(SECRET_CANARY),
                "stderr exposed canary: {stderr}"
            );

            // The stripped copy is refused at load and its control fails closed with <run>,
            // both for the unchanged and the changed import, with zero canary.
            let stripped = strip_order_lines(&fixture, &tape, "canary-two-gate-stripped.ndjson");
            let control = orderless_control(&fixture, &tape, "canary-two-gate-control.ndjson");
            for arg_val in ["orig", "changed"] {
                fs::write(
                    fixture.file("payload.js"),
                    format!("export const arg = {};", json!(arg_val)),
                )
                .unwrap();
                assert_gap_refused(
                    &fixture,
                    worker()
                        .env_remove("CANARY_SECRET")
                        .env("RUST_LOG", "debug")
                        .args(["replay", &stripped, "--script", &fixture.script()]),
                    &stripped,
                    &[SECRET_CANARY],
                )
                .await;
                let (events, stdout, stderr) = run_command_streams(
                    worker()
                        .env_remove("CANARY_SECRET")
                        .env("RUST_LOG", "debug")
                        .args(["replay", &control, "--script", &fixture.script()]),
                    1,
                )
                .await;
                assert_chronology_miss(&events);
                assert!(
                    !stdout.contains(SECRET_CANARY),
                    "stdout exposed canary: {stdout}"
                );
                assert!(
                    !stderr.contains(SECRET_CANARY),
                    "stderr exposed canary: {stderr}"
                );
            }
            assert!(!Path::new(&fixture.file("canary-dispatched")).exists());
        }

        // Part B: Unambiguous single-reply orderless refusal without token + ordinary counterpart + changed/drifted.
        let unseen_cmd = format!("extra_{SECRET_CANARY}");
        for protected_live in [true, false] {
            let fixture = Fixture::from_source(
                &r#"
import { file } from "orno";
import * as payload from "./payload.js";
export const secrets = ["CANARY_SECRET"];
export { plan } from "./plan.js";
export async function run(ctx) {
    await ctx.agent.primary("spend");
    void ctx.cmd.held();
    for (;;) {
        try { file("held-entered"); break; } catch {}
    }
    void ctx.cmd["__CANARY_CMD__"]([payload.arg]);
    if (payload.extra) void ctx.cmd[payload.extra]();
    return "discarded";
}
"#
                .replace("__CANARY_CMD__", &canary_cmd),
            );
            let mut declaration = mcp_drain_plan(&fixture);
            declaration.as_object_mut().unwrap().remove("git");
            declaration["budget"]["max_cmd_calls"] = json!(10);
            declaration["commands"]["held"] = json!({"argv": ["python3", "-c", HELD_EXECUTOR]});
            declaration["commands"][&canary_cmd] =
                json!({"argv": ["touch", fixture.file("canary-dispatched")]});
            declaration["commands"][&unseen_cmd] =
                json!({"argv": ["touch", fixture.file("extra-dispatched")]});
            write_mcp_drain_plan(&fixture, &declaration);
            fs::write(fixture.file("payload.js"), "export const arg = 'orig';").unwrap();

            let tape = fixture.file("single-reply-canary.ndjson");
            let mut cmd = worker();
            cmd.current_dir(fixture.dir.path())
                .env(
                    "CANARY_SECRET",
                    if protected_live {
                        SECRET_CANARY
                    } else {
                        "unrelated-secret-value"
                    },
                )
                .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
                .env("ORNO_TEST_SCRIPTED_TAPE", fixture.file("replies.json"))
                .args([
                    "run",
                    &fixture.script(),
                    "--record",
                    &tape,
                    "--max-parallel",
                    "1",
                ]);
            let mut run = Live::start(&mut cmd);
            let mut signal_sent = false;
            let attempt = catch_fixture_panic(async {
                run.through(|e| e["type"] == "mcp_server_shutting_down")
                    .await;
                fixture_file(&fixture.file("held-entered")).await;
                fixture_file(&fixture.file("draining")).await;
                run.signal(Signal::TERM);
                signal_sent = true;
                run.diagnostic("SIGTERM received").await;
                fs::write(fixture.file("release"), "").unwrap();
                run.wait(143).await;
                assert_fixture_peer_exited(&fixture, "mcp").await;
                assert_fixture_peer_exited(&fixture, "held").await;
            })
            .await;
            if let Err(panic) = attempt {
                release_fixture_peer(&fixture, "held-stop");
                reap_failed_mcp_run(&mut run.child, &fixture, signal_sent).await;
                if let Err(error) = wait_for_fixture_peer(&fixture, "held").await {
                    report_cleanup_error(&error);
                }
                resume_unwind(panic);
            }
            let live = run.events;
            let end = assert_interrupted(&live);
            assert_eq!(end["usage"]["total_tokens"], 7);
            if protected_live {
                assert!(
                    !fs::read_to_string(&tape).unwrap().contains(SECRET_CANARY),
                    "single-reply refusal tape exposed canary"
                );
            }

            let stripped = strip_order_lines(&fixture, &tape, "single-reply-stripped.ndjson");
            for arg_val in ["changed", "orig"] {
                fs::write(
                    fixture.file("payload.js"),
                    format!("export const arg = {};", json!(arg_val)),
                )
                .unwrap();
                assert_gap_refused(
                    &fixture,
                    worker()
                        .env_remove("CANARY_SECRET")
                        .env("RUST_LOG", "debug")
                        .args(["replay", &stripped, "--script", &fixture.script()]),
                    &stripped,
                    &[SECRET_CANARY],
                )
                .await;
            }
            let orderless = orderless_control(&fixture, &tape, "single-reply-orderless.ndjson");
            for recording in [&tape, &orderless] {
                let (offline, stdout, stderr) = run_command_streams(
                    worker()
                        .env_remove("CANARY_SECRET")
                        .env("RUST_LOG", "debug")
                        .args(["replay", recording, "--script", &fixture.script()]),
                    1,
                )
                .await;
                let replayed = assert_interrupted(&offline);
                assert_eq!(replayed["usage"], end["usage"]);
                if protected_live {
                    assert!(!stdout.contains(SECRET_CANARY), "stdout exposed canary");
                    assert!(!stderr.contains(SECRET_CANARY), "stderr exposed canary");
                }
            }

            if protected_live {
                assert_unseen_call_after_fifo(
                    &fixture,
                    [&tape, &orderless],
                    &unseen_cmd,
                    SECRET_CANARY,
                )
                .await;
                // Changed protected request (same ID) -> synthetic privacy-refusal:* ID, zero canary.
                fs::write(fixture.file("payload.js"), "export const arg = 'changed';").unwrap();
                for recording in [&tape, &orderless] {
                    let (events, stdout, stderr) = run_command_streams(
                        worker()
                            .env_remove("CANARY_SECRET")
                            .env("RUST_LOG", "debug")
                            .args(["replay", recording, "--script", &fixture.script()]),
                        1,
                    )
                    .await;
                    let error = &terminal(&events)["error"];
                    assert_eq!(error["kind"], "replay_miss", "{events:?}");
                    assert!(
                        error["node_id"]
                            .as_str()
                            .is_some_and(|id| id.starts_with("privacy-refusal:")),
                        "{events:?}"
                    );
                    assert_eq!(error["reason"], "its request differs from the recorded one");
                    assert!(!stdout.contains(SECRET_CANARY), "stdout exposed canary");
                    assert!(!stderr.contains(SECRET_CANARY), "stderr exposed canary");
                }

                // Changed protected request with drifted refusal node_hash -> masked <run>, zero canary.
                for (base, out_name) in [
                    (&tape, "drifted-ordered.ndjson"),
                    (&orderless, "drifted-orderless.ndjson"),
                ] {
                    let mut drifted_entries = lines(base);
                    let m = drifted_entries
                        .iter_mut()
                        .find(|e| e["type"] == "interrupted")
                        .unwrap();
                    m["queued"][0]["node_hash"] = json!("0".repeat(64));
                    let drifted = fixture.file(out_name);
                    write_lines(&drifted, &drifted_entries);
                    let (events, stdout, stderr) = run_command_streams(
                        worker()
                            .env_remove("CANARY_SECRET")
                            .env("RUST_LOG", "debug")
                            .args(["replay", &drifted, "--script", &fixture.script()]),
                        1,
                    )
                    .await;
                    let error = &terminal(&events)["error"];
                    assert_eq!(error["kind"], "replay_miss", "{events:?}");
                    assert_eq!(error["node_id"], "<run>", "{events:?}");
                    assert!(!stdout.contains(SECRET_CANARY), "stdout exposed canary");
                    assert!(!stderr.contains(SECRET_CANARY), "stderr exposed canary");
                }
            }
            assert!(!Path::new(&fixture.file("canary-dispatched")).exists());
        }
    }

    async fn assert_unseen_call_after_fifo(
        fixture: &Fixture,
        recordings: [&str; 2],
        unseen_cmd: &str,
        canary: &str,
    ) {
        fs::write(
            fixture.file("payload.js"),
            format!("export const arg = 'orig', extra = {};", json!(unseen_cmd)),
        )
        .unwrap();
        for recording in recordings {
            let tape_before = fs::read_to_string(recording).unwrap();
            assert!(!tape_before.contains(canary));
            let (events, stdout, stderr) = run_command_streams(
                worker()
                    .env_remove("CANARY_SECRET")
                    .env("RUST_LOG", "debug")
                    .args(["replay", recording, "--script", &fixture.script()]),
                1,
            )
            .await;
            let end = terminal(&events);
            let error = &end["error"];
            assert_eq!(error["kind"], "replay_miss");
            assert_eq!(error["reason"], "the recording has no such call");
            assert!(
                error["node_id"] == "<run>",
                "an unknown name after the exact FIFO must be masked"
            );
            assert!(!stdout.contains(canary), "stdout exposed an unproved name");
            assert!(!stderr.contains(canary), "stderr exposed an unproved name");
            assert_eq!(end["usage"]["total_tokens"], 7);
            assert_eq!(
                events
                    .iter()
                    .map(|line| &line["event"])
                    .filter(|event| event["type"] == "run_finished")
                    .count(),
                1,
            );
            let starts: Vec<_> = events
                .iter()
                .map(|line| &line["event"])
                .filter(|event| event["type"] == "node_started")
                .map(|event| &event["node_id"])
                .collect();
            assert_eq!(starts, [&json!("primary#1"), &json!("held#1")]);
            assert!(end["output"].is_null());
            assert!(!Path::new(&fixture.file("extra-dispatched")).exists());
            assert_eq!(fs::read_to_string(recording).unwrap(), tape_before);
        }
    }
}

// One spy command, so every live effect lands in `spy.log` and replay can prove it ran none.
#[cfg(unix)]
mod portable {
    use std::fs;
    use std::path::Path;

    use assert_cmd::Command;
    use orno_core::execution::digest_of;
    use serde_json::{Value, json};

    use super::{orno, stream};

    const PLAN: &str = r#"export const env = ["ORNO_TEST_ARG"];
export function plan() {
  return {
    workflow: "portable-demo",
    budget: { max_agent_calls: 1, max_cmd_calls: 4, timeout_secs: 30 },
    commands: { spy: { argv: ["sh", "-c", "printf '%s\\n' \"$1\" >> spy.log; printf '%s' \"$1\"", "spy"] } },
  };
}
"#;
    const THREE: &str = r#"["one", ctx.env.ORNO_TEST_ARG, "three"]"#;
    const UNUSED_CALLS: &str = "run() finished before consuming the recorded calls";

    struct SpyDir {
        dir: tempfile::TempDir,
    }

    type Effects = (Option<Vec<u8>>, bool);

    impl SpyDir {
        fn new() -> Self {
            let x = Self {
                dir: tempfile::tempdir().expect("tempdir"),
            };
            x.script("three_call.js", PLAN, THREE);
            x.script("two_call.js", PLAN, r#"["one", "two"]"#);
            x.script("one_call.js", PLAN, r#"["one"]"#);
            x.script("empty_call.js", PLAN, r#"[""]"#);
            x
        }

        fn script(&self, name: &str, plan: &str, args: &str) {
            let source = format!(
                "{plan}export async function run(ctx) {{\n  const out = [];\n  \
                 for (const a of {args}) out.push((await ctx.cmd.spy([a])).stdout);\n  \
                 return out;\n}}\n"
            );
            fs::write(self.path(name), source).expect("write spy script");
        }

        fn path(&self, name: &str) -> String {
            self.dir.path().join(name).display().to_string()
        }

        fn cmd(&self) -> Command {
            let mut cmd = orno();
            cmd.env_remove("ORNO_TEST_ARG").current_dir(self.dir.path());
            cmd
        }

        fn live(&self, arg: &str) -> Command {
            let mut cmd = self.cmd();
            cmd.env("ORNO_TEST_ARG", arg);
            cmd
        }

        fn record(&self, script: &str, arg: &str, tape: &str) -> Vec<Value> {
            let out = self
                .live(arg)
                .args(["run", &self.path(script), "--record", &self.path(tape)])
                .assert()
                .success();
            stream(&out.get_output().stdout)
        }

        fn spy_log(&self) -> Option<Vec<u8>> {
            fs::read(self.path("spy.log")).ok()
        }

        /// The `--record` half is evidence only where the command was given that path.
        fn effects(&self, record: &str) -> Effects {
            (self.spy_log(), Path::new(&self.path(record)).exists())
        }

        fn bytes(&self, name: &str) -> Vec<u8> {
            fs::read(self.path(name)).expect("read fixture file")
        }

        fn lines(&self, name: &str) -> Vec<Value> {
            String::from_utf8(self.bytes(name))
                .expect("UTF-8 tape")
                .lines()
                .map(|line| serde_json::from_str(line).expect("one tape entry per line"))
                .collect()
        }

        /// The SDK form of a CLI tape: a `python` host and no script, every other line unchanged.
        fn python_copy(&self, from: &str, to: &str) {
            let text = String::from_utf8(self.bytes(from)).expect("UTF-8 tape");
            let (head, rest) = text.split_once('\n').expect("header line");
            let mut header: Value = serde_json::from_str(head).expect("header JSON");
            header["host"] = json!("python");
            header
                .as_object_mut()
                .expect("header object")
                .remove("script")
                .expect("a CLI header names its script");
            fs::write(self.path(to), format!("{header}\n{rest}")).expect("write SDK tape");
        }
    }

    fn output(events: &[Value]) -> &Value {
        &run_finished(events)["output"]
    }

    fn run_finished(events: &[Value]) -> &Value {
        &events
            .iter()
            .rev()
            .find(|envelope| envelope["event"]["type"] == "run_finished")
            .expect("run finished event")["event"]
    }

    fn nodes(events: &[Value], kind: &str) -> Vec<String> {
        events
            .iter()
            .map(|envelope| &envelope["event"])
            .filter(|event| event["type"] == kind)
            .map(|event| event["node_id"].as_str().expect("node id").to_owned())
            .collect()
    }

    /// A pre-run refusal: exit 1, no event bytes, and stderr naming the reason.
    fn refused(cmd: &mut Command, reason: &str) -> String {
        let out = cmd.assert().code(1);
        let out = out.get_output();
        assert!(out.stdout.is_empty(), "refusal emitted events: {out:?}");
        let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(stderr.contains(reason), "missing {reason:?}: {stderr}");
        stderr
    }

    #[test]
    fn cli_recording_header_is_format_2() {
        let x = SpyDir::new();
        let events = x.record("three_call.js", "a", "rec.ndjson");
        assert_eq!(output(&events), &json!(["one", "a", "three"]));
        assert_eq!(x.spy_log().as_deref(), Some(&b"one\na\nthree\n"[..]));

        let header = &x.lines("rec.ndjson")[0];
        assert_eq!(header["format_version"], 2);
        assert_eq!(header["host"], "cli");
        assert_eq!(header["workflow"], "portable-demo");
        let digest = digest_of(Path::new(&x.path("three_call.js"))).expect("script digest");
        assert_eq!(header["script"]["blake3"], digest.as_str());
    }

    #[test]
    fn cli_empty_stdout_round_trips_as_ran() {
        let x = SpyDir::new();
        let events = x.record("empty_call.js", "a", "rec.ndjson");
        assert_eq!(output(&events), &json!([""]));
        assert_eq!(x.spy_log().as_deref(), Some(&b"\n"[..]));

        let before = x.effects("none.ndjson");
        let replayed = x
            .cmd()
            .args(["replay", &x.path("rec.ndjson")])
            .assert()
            .success();
        assert_eq!(output(&stream(&replayed.get_output().stdout)), &json!([""]));
        assert_eq!(x.effects("none.ndjson"), before);
    }

    #[test]
    fn cli_v1_tape_is_refused_by_replay_and_resume() {
        let x = SpyDir::new();
        fs::write(
            x.path("v1.js"),
            "export function plan() {\n  return {\n    \
             budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 30 },\n    \
             commands: { echo: { argv: [\"echo\"] } },\n  };\n}\n\
             export async function run(ctx) { return (await ctx.cmd.echo([\"hi\"])).stdout; }\n",
        )
        .expect("write v1 script");
        let header = json!({
            "type": "header", "format_version": 1,
            "script": { "path": "v1.js", "blake3": "0".repeat(64) },
            "run_id": "run_01M9DDSG88FMKWYQMYDZCK8VGH", "clock_ms": 1.0, "env": {},
        });
        let call = json!({
            "type": "call", "node_id": "echo#1", "request_hash": "h", "failure": null,
            "result": { "stdout": "hi\n", "stderr": "", "exit_code": 0 },
            "usage": { "tokens": 0, "input_tokens": 0, "output_tokens": 0 },
            "events": [],
        });
        fs::write(x.path("v1.ndjson"), format!("{header}\n{call}\n")).expect("write v1 tape");
        let before = x.effects("out.ndjson");

        refused(
            x.cmd().args(["replay", &x.path("v1.ndjson")]),
            "record the run again",
        );
        refused(
            x.cmd().args([
                "run",
                &x.path("v1.js"),
                "--resume",
                &x.path("v1.ndjson"),
                "--record",
                &x.path("out.ndjson"),
            ]),
            "record the run again",
        );
        assert_eq!(x.effects("out.ndjson"), before);
    }

    #[test]
    fn cli_resume_refuses_identity_mismatch_before_effects() {
        let x = SpyDir::new();
        x.record("three_call.js", "a", "rec.ndjson");
        x.script(
            "renamed.js",
            &PLAN.replace("\"portable-demo\"", "\"beta-flow\""),
            THREE,
        );
        let source = x.bytes("rec.ndjson");
        let before = x.effects("out.ndjson");

        let stderr = refused(
            x.live("a").args([
                "run",
                &x.path("renamed.js"),
                "--resume",
                &x.path("rec.ndjson"),
                "--record",
                &x.path("out.ndjson"),
            ]),
            "the recording's workflow differs from the plan's",
        );
        assert!(!stderr.contains("beta-flow"), "{stderr}");
        assert!(!stderr.contains("portable-demo"), "{stderr}");
        assert_eq!(x.effects("out.ndjson"), before);
        assert_eq!(x.bytes("rec.ndjson"), source);
    }

    #[test]
    fn cli_replay_of_sdk_tape_requires_script_and_identity() {
        let x = SpyDir::new();
        x.record("three_call.js", "a", "rec.ndjson");
        x.python_copy("rec.ndjson", "py.ndjson");
        x.script(
            "bare.js",
            &PLAN.replace("    workflow: \"portable-demo\",\n", ""),
            THREE,
        );
        let before = x.effects("none.ndjson");
        let tape = x.path("py.ndjson");

        let stderr = refused(
            x.cmd().args(["replay", &tape]),
            "was recorded by python; pass --script <pipeline.js>",
        );
        assert!(stderr.contains(&tape), "{stderr}");
        refused(
            x.cmd()
                .args(["replay", &tape, "--script", &x.path("bare.js")]),
            "workflow identity must match: only the recording names a workflow",
        );
        let replayed = x
            .cmd()
            .args(["replay", &tape, "--script", &x.path("three_call.js")])
            .assert()
            .success();
        let events = stream(&replayed.get_output().stdout);
        let spies = ["spy#1", "spy#2", "spy#3"];
        assert_eq!(nodes(&events, "node_started"), spies);
        assert_eq!(nodes(&events, "node_finished"), spies);
        assert_eq!(output(&events), &json!(["one", "a", "three"]));
        assert_eq!(x.effects("none.ndjson"), before);
    }

    #[test]
    fn cli_record_refuses_unsafe_workflows_and_plain_runs_succeed() {
        const ADMISSION: &str = "the plan's workflow name is not safe to store in a recording";
        let x = SpyDir::new();
        let secret_plan = format!(
            "import {{ secret }} from \"orno\";\nexport const secrets = [\"TOKEN\"];\n{}",
            PLAN.replace("\"portable-demo\"", "\"placeholder-token\"").replace(
                "commands: { spy:",
                "commands: { peek: { argv: [\"true\"], env: { TOKEN: secret(\"TOKEN\") } }, spy:",
            )
        );
        x.script("secret_workflow.js", &secret_plan, THREE);
        x.script(
            "pii_workflow.js",
            &PLAN.replace(
                "    budget:",
                "    middleware: { pii: { fields: [{ id: \"flow\", pointer: \"/workflow\", action: \"redact\" }] } },\n    budget:",
            ),
            THREE,
        );

        for script in ["secret_workflow.js", "pii_workflow.js"] {
            let plain = x
                .live("a")
                .args(["run", &x.path(script)])
                .assert()
                .success();
            assert_eq!(
                output(&stream(&plain.get_output().stdout)),
                &json!(["one", "a", "three"]),
                "{script}"
            );

            let before = x.effects("rec.ndjson");
            let stderr = refused(
                x.live("a")
                    .args(["run", &x.path(script), "--record", &x.path("rec.ndjson")]),
                ADMISSION,
            );
            assert!(!stderr.contains("placeholder-token"), "{script}: {stderr}");
            assert!(!stderr.contains("portable-demo"), "{script}: {stderr}");
            assert_eq!(x.effects("rec.ndjson"), before, "{script}");
        }
    }

    #[test]
    fn cli_record_admits_a_safe_workflow_under_secrets_and_pii() {
        let x = SpyDir::new();
        // The refusal test's secret and PII settings, with a workflow neither of them touches.
        let secret_plan = format!(
            "import {{ secret }} from \"orno\";\nexport const secrets = [\"TOKEN\"];\n{}",
            PLAN.replace(
                "commands: { spy:",
                "commands: { peek: { argv: [\"true\"], env: { TOKEN: secret(\"TOKEN\") } }, spy:",
            )
        );
        x.script("secret_safe.js", &secret_plan, THREE);
        x.script(
            "pii_safe.js",
            &PLAN.replace(
                "    budget:",
                "    middleware: { pii: { fields: [{ id: \"note\", pointer: \"/note\", action: \"redact\" }] } },\n    budget:",
            ),
            THREE,
        );

        for (script, tape) in [
            ("secret_safe.js", "secret.ndjson"),
            ("pii_safe.js", "pii.ndjson"),
        ] {
            let (log, recorded) = x.effects(tape);
            assert!(!recorded, "{script}");
            let events = x.record(script, "a", tape);
            assert_eq!(output(&events), &json!(["one", "a", "three"]), "{script}");
            let mut expected_log = log.unwrap_or_default();
            expected_log.extend_from_slice(b"one\na\nthree\n");
            assert_eq!(x.effects(tape), (Some(expected_log), true), "{script}");

            let lines = x.lines(tape);
            assert_eq!(lines[0]["format_version"], 2, "{script}");
            assert_eq!(lines[0]["host"], "cli", "{script}");
            assert_eq!(lines[0]["workflow"], "portable-demo", "{script}");
            let calls: Vec<&str> = lines
                .iter()
                .filter(|line| line["type"] == "call")
                .map(|line| line["node_id"].as_str().expect("call node id"))
                .collect();
            assert_eq!(calls, ["spy#1", "spy#2", "spy#3"], "{script}");
        }
    }

    fn spy_one_events(events: &[Value]) -> Vec<Value> {
        events
            .iter()
            .filter(|envelope| envelope["event"]["node_id"] == "spy#1")
            .cloned()
            .collect()
    }

    fn spy_one_call(lines: &[Value]) -> Value {
        lines
            .iter()
            .find(|line| line["type"] == "call" && line["node_id"] == "spy#1")
            .expect("spy#1 call")
            .clone()
    }

    #[test]
    fn cli_resume_goes_live_from_first_miss_and_combined_tape_replays() {
        let x = SpyDir::new();
        let recorded = x.record("three_call.js", "a", "rec.ndjson");
        let source = x.bytes("rec.ndjson");

        let resumed = x
            .live("b")
            .args([
                "run",
                &x.path("three_call.js"),
                "--resume",
                &x.path("rec.ndjson"),
                "--record",
                &x.path("out.ndjson"),
            ])
            .assert()
            .success();
        let resumed = stream(&resumed.get_output().stdout);
        assert_eq!(output(&resumed), &json!(["one", "b", "three"]));
        assert_eq!(
            x.spy_log().as_deref(),
            Some(&b"one\na\nthree\nb\nthree\n"[..])
        );
        assert_eq!(x.bytes("rec.ndjson"), source);

        assert_eq!(spy_one_events(&resumed), spy_one_events(&recorded));

        let source_lines = x.lines("rec.ndjson");
        let out_lines = x.lines("out.ndjson");
        let calls: Vec<&Value> = out_lines
            .iter()
            .filter(|line| line["type"] == "call")
            .collect();
        assert_eq!(calls.len(), 3);
        let (old, new) = (spy_one_call(&source_lines), spy_one_call(&out_lines));
        for field in ["result", "usage", "order"] {
            assert_eq!(new[field], old[field], "{field}");
        }
        let header = &out_lines[0];
        assert_eq!(header["format_version"], 2);
        assert_eq!(header["host"], "cli");
        assert_eq!(header["workflow"], "portable-demo");

        let before = x.effects("none.ndjson");
        let replayed = x
            .cmd()
            .args(["replay", &x.path("out.ndjson")])
            .assert()
            .success();
        assert_eq!(
            output(&stream(&replayed.get_output().stdout)),
            &json!(["one", "b", "three"])
        );
        assert_eq!(x.effects("none.ndjson"), before);
    }

    #[test]
    fn cli_replay_of_two_call_python_tape_with_one_call_script_misses() {
        let x = SpyDir::new();
        x.record("two_call.js", "a", "rec.ndjson");
        x.python_copy("rec.ndjson", "py.ndjson");
        let before = x.effects("none.ndjson");

        let missed = x
            .cmd()
            .args([
                "replay",
                &x.path("py.ndjson"),
                "--script",
                &x.path("one_call.js"),
            ])
            .assert()
            .code(1);
        let events = stream(&missed.get_output().stdout);
        assert_eq!(nodes(&events, "node_started"), ["spy#1"]);
        assert_eq!(nodes(&events, "node_finished"), ["spy#1"]);
        let finished = events
            .iter()
            .map(|envelope| &envelope["event"])
            .find(|event| event["type"] == "node_finished")
            .expect("spy#1 finished");
        assert!(finished["failure"].is_null(), "{finished:?}");
        let error = &run_finished(&events)["error"];
        assert_eq!(error["kind"], "replay_miss");
        assert_eq!(error["node_id"], "<run>");
        assert_eq!(error["reason"], UNUSED_CALLS);
        assert_eq!(x.effects("none.ndjson"), before);
    }

    fn call_node(line: &str) -> Option<String> {
        let entry: Value = serde_json::from_str(line).expect("tape entry");
        (entry["type"] == "call")
            .then(|| entry["node_id"].as_str().map(str::to_owned))
            .flatten()
    }

    /// Writes `gapped.ndjson` without spy#2 and `torn.ndjson` with spy#2 torn after spy#3;
    /// returns spy#2's first position.
    fn write_gapped_tapes(x: &SpyDir, text: &str) -> u64 {
        let second: Value = text
            .lines()
            .find(|line| call_node(line).as_deref() == Some("spy#2"))
            .map(|line| serde_json::from_str(line).expect("spy#2 entry"))
            .expect("spy#2 is recorded");
        let k = second["order"][0].as_u64().expect("spy#2 has a position");
        let kept: Vec<&str> = text
            .lines()
            .filter(|line| call_node(line).as_deref() != Some("spy#2"))
            .collect();
        fs::write(x.path("gapped.ndjson"), format!("{}\n", kept.join("\n"))).expect("gapped");
        // Tearing spy#2 after the complete spy#3 still leaves its positions missing.
        fs::write(
            x.path("torn.ndjson"),
            format!(
                "{}\n{{\"type\":\"call\",\"node_id\":\"spy#2\",\"or",
                kept.join("\n")
            ),
        )
        .expect("torn gapped");
        k
    }

    /// Cutting spy#3 instead leaves a contiguous prefix: it loads and misses at spy#2.
    fn assert_contiguous_prefix_misses(x: &SpyDir, text: &str, before: &Effects) {
        let prefix: Vec<&str> = text
            .lines()
            .filter(|line| !matches!(call_node(line).as_deref(), Some("spy#2" | "spy#3")))
            .collect();
        fs::write(
            x.path("prefix.ndjson"),
            format!(
                "{}\n{{\"type\":\"call\",\"node_id\":\"spy#3\",\"or",
                prefix.join("\n")
            ),
        )
        .expect("torn contiguous prefix");
        let missed = x
            .cmd()
            .args(["replay", &x.path("prefix.ndjson")])
            .assert()
            .code(1);
        let events = stream(&missed.get_output().stdout);
        assert_eq!(
            nodes(&events, "node_finished").first().map(String::as_str),
            Some("spy#1")
        );
        let error = &run_finished(&events)["error"];
        assert_eq!(error["kind"], "replay_miss");
        assert_eq!(error["node_id"], "spy#2");
        assert_eq!(&x.effects("none.ndjson"), before);
    }

    #[test]
    fn cli_gapped_recording_is_refused_by_replay_and_resumes_live() {
        let x = SpyDir::new();
        x.record("three_call.js", "a", "rec.ndjson");
        let text = String::from_utf8(x.bytes("rec.ndjson")).expect("UTF-8 tape");
        let k = write_gapped_tapes(&x, &text);

        let reason = format!("position {k} is missing");
        let before = x.effects("none.ndjson");
        for tape in ["gapped.ndjson", "torn.ndjson"] {
            let stderr = refused(x.cmd().args(["replay", &x.path(tape)]), &reason);
            assert!(!stderr.contains("spy"), "{tape}: {stderr}");
        }
        assert_eq!(x.effects("none.ndjson"), before);
        assert_contiguous_prefix_misses(&x, &text, &before);

        let gapped = x.bytes("gapped.ndjson");
        let resumed = x
            .live("a")
            .args([
                "run",
                &x.path("three_call.js"),
                "--resume",
                &x.path("gapped.ndjson"),
                "--record",
                &x.path("out.ndjson"),
            ])
            .assert()
            .success();
        assert_eq!(
            output(&stream(&resumed.get_output().stdout)),
            &json!(["one", "a", "three"])
        );
        assert_eq!(
            x.spy_log().as_deref(),
            Some(&b"one\na\nthree\na\nthree\n"[..])
        );
        assert_eq!(x.bytes("gapped.ndjson"), gapped);

        let before = x.effects("none.ndjson");
        let replayed = x
            .cmd()
            .args(["replay", &x.path("out.ndjson")])
            .assert()
            .success();
        assert_eq!(
            output(&stream(&replayed.get_output().stdout)),
            &json!(["one", "a", "three"])
        );
        assert_eq!(x.effects("none.ndjson"), before);
    }
}

#[cfg(all(unix, feature = "test-transport"))]
mod deferred_mcp_cli {
    use std::io::{BufReader, Read};
    use std::path::{Path, PathBuf};
    use std::process::{Child, Command, Stdio};
    use std::time::{Duration, Instant};

    use serde_json::{Value, json};

    use super::{PROVIDER_KEY_ENVS, stream};

    const CLI_WAIT: Duration = Duration::from_secs(25);

    const FAKE_CLI_MCP: &str = r#"
import json, os, sys
spawns, calls, pid_file = sys.argv[1], sys.argv[2], sys.argv[3]
with open(spawns, "a", encoding="utf-8") as fh:
    fh.write("spawn\n")
    fh.flush()
with open(pid_file, "a", encoding="utf-8") as fh:
    fh.write(f"{os.getpid()}\n")
    fh.flush()
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    method = msg.get("method", "")
    mid = msg.get("id")
    if method == "initialize":
        res = {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}},
               "serverInfo": {"name": "fixture", "version": "1"}}
    elif method == "tools/list":
        res = {"tools": [{
            "name": "echo", "description": "Echo",
            "inputSchema": {"type": "object", "properties": {"message": {"type": "string"}}, "required": ["message"]},
        }]}
    elif method == "tools/call":
        text = msg.get("params", {}).get("arguments", {}).get("message", "")
        with open(calls, "a", encoding="utf-8") as fh:
            fh.write(f"echo:{text}\n")
            fh.flush()
        res = {"content": [{"type": "text", "text": f"echo:{text}"}], "isError": False}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": res}), flush=True)
"#;

    struct PidFileGuard {
        pid_file: PathBuf,
        script_marker: String,
        disarmed: bool,
    }

    impl PidFileGuard {
        fn new(pid_file: PathBuf, script: &Path) -> Self {
            Self {
                pid_file,
                script_marker: script.display().to_string(),
                disarmed: false,
            }
        }

        fn disarm(&mut self) {
            self.disarmed = true;
        }
    }

    fn pid_matches_marker(pid: u32, marker: &str) -> bool {
        #[cfg(target_os = "linux")]
        {
            std::fs::read(format!("/proc/{pid}/cmdline"))
                .is_ok_and(|bytes| String::from_utf8_lossy(&bytes).contains(marker))
        }
        #[cfg(not(target_os = "linux"))]
        {
            let Ok(out) = Command::new("ps")
                .args(["-o", "args=", "-p", &pid.to_string()])
                .output()
            else {
                return false;
            };
            out.status.success() && String::from_utf8_lossy(&out.stdout).contains(marker)
        }
    }

    impl Drop for PidFileGuard {
        fn drop(&mut self) {
            if self.disarmed {
                return;
            }
            let Ok(text) = std::fs::read_to_string(&self.pid_file) else {
                return;
            };
            for line in text.lines() {
                if let Ok(pid) = line.trim().parse::<u32>()
                    && pid_matches_marker(pid, &self.script_marker)
                {
                    drop(Command::new("kill").args(["-9", &pid.to_string()]).output());
                }
            }
        }
    }

    struct ChildGuard(Option<Child>);

    impl Drop for ChildGuard {
        fn drop(&mut self) {
            if let Some(mut child) = self.0.take() {
                drop(child.kill());
                drop(child.wait());
            }
        }
    }

    fn spawn_pipe_reader(pipe: impl Read + Send + 'static) -> std::sync::mpsc::Receiver<Vec<u8>> {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            BufReader::new(pipe).read_to_end(&mut buf).unwrap();
            drop(tx.send(buf));
        });
        rx
    }

    fn run_orno_bounded(args: &[&str], envs: &[(&str, &str)]) -> Vec<u8> {
        let mut cmd = Command::new(assert_cmd::cargo::cargo_bin!("orno"));
        for key in PROVIDER_KEY_ENVS {
            cmd.env_remove(key);
        }
        cmd.env("TOKEN", "placeholder-token")
            .env_remove("ORNO_TEST_LLM_TRANSPORT")
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (k, v) in envs {
            cmd.env(k, v);
        }
        let mut child = cmd.spawn().expect("spawn orno");
        let out_rx = spawn_pipe_reader(child.stdout.take().expect("piped stdout"));
        let err_rx = spawn_pipe_reader(child.stderr.take().expect("piped stderr"));
        let mut guard = ChildGuard(Some(child));
        let deadline = Instant::now() + CLI_WAIT;
        let status = loop {
            if let Some(status) = guard.0.as_mut().unwrap().try_wait().expect("try_wait") {
                guard.0 = None;
                break status;
            }
            assert!(
                Instant::now() < deadline,
                "orno {args:?} did not finish within {CLI_WAIT:?}"
            );
            std::thread::sleep(Duration::from_millis(25));
        };
        let stdout = out_rx
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap_or_else(|err| {
                panic!("orno {args:?} stdout did not close within {CLI_WAIT:?}: {err}")
            });
        let stderr = err_rx
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap_or_else(|err| {
                panic!("orno {args:?} stderr did not close within {CLI_WAIT:?}: {err}")
            });
        assert!(
            status.success(),
            "orno {args:?} failed ({status}): {}",
            String::from_utf8_lossy(&stderr)
        );
        stdout
    }

    fn assert_all_pids_dead(pid_file: &Path, marker: &str, bound: Duration) {
        let text = std::fs::read_to_string(pid_file)
            .unwrap_or_else(|err| panic!("expected PID log {}: {err}", pid_file.display()));
        let pids: Vec<u32> = text
            .lines()
            .filter_map(|l| l.trim().parse::<u32>().ok())
            .collect();
        assert!(
            !pids.is_empty(),
            "PID log {} had no recorded PIDs",
            pid_file.display()
        );
        for pid in pids {
            let deadline = Instant::now() + bound;
            while Instant::now() < deadline && pid_matches_marker(pid, marker) {
                let out = Command::new("ps")
                    .args(["-o", "stat=", "-p", &pid.to_string()])
                    .output()
                    .expect("ps available");
                let stat = String::from_utf8_lossy(&out.stdout);
                if !out.status.success() || stat.trim().is_empty() || stat.trim().starts_with('Z') {
                    break;
                }
                std::thread::sleep(Duration::from_millis(25));
            }
            if pid_matches_marker(pid, marker) {
                let out = Command::new("ps")
                    .args(["-o", "stat=", "-p", &pid.to_string()])
                    .output()
                    .expect("ps available");
                let stat = String::from_utf8_lossy(&out.stdout);
                assert!(
                    !out.status.success() || stat.trim().is_empty() || stat.trim().starts_with('Z'),
                    "process {pid} stayed alive past {bound:?}"
                );
            }
        }
    }

    fn read_lines(path: &Path) -> Vec<String> {
        match std::fs::read_to_string(path) {
            Ok(text) => text
                .lines()
                .filter(|l| !l.is_empty())
                .map(str::to_owned)
                .collect(),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(err) => panic!("read {}: {err}", path.display()),
        }
    }

    fn mcp_events(events: &[Value]) -> Vec<(String, String)> {
        events
            .iter()
            .filter_map(|env| {
                let kind = env["event"]["type"].as_str()?;
                matches!(
                    kind,
                    "mcp_server_starting"
                        | "mcp_server_handshaked"
                        | "mcp_server_shutting_down"
                        | "mcp_server_exited"
                )
                .then(|| {
                    (
                        kind.to_owned(),
                        env["event"]["server"].as_str().unwrap_or("").to_owned(),
                    )
                })
            })
            .collect()
    }

    fn write_fixture_files(dir: &Path) -> (PathBuf, PathBuf, PathBuf, PathBuf, PidFileGuard) {
        let server = dir.join("mcp.py");
        let spawns = dir.join("spawns.log");
        let calls = dir.join("calls.log");
        let pid_file = dir.join("server.pid");
        std::fs::write(&server, FAKE_CLI_MCP).unwrap();
        let script = dir.join("pipeline.js");
        let cmd_json = json!(["python3", server, spawns, calls, pid_file]);
        let js = format!(
            r#"
export const env = ["MODE"];
export function plan() {{
  return {{
    budget: {{ max_agent_calls: 2, max_cmd_calls: 2, timeout_secs: 30 }},
    commands: {{ step_a: {{ argv: ["echo"] }} }},
    agents: {{ worker: {{
      model: "m", provider: "openai", allowed_tools: ["mcp.fixture.*"],
      policy: {{ max_iterations: 4, max_total_tokens: 10000, max_tool_calls: 2,
        max_subagent_depth: 0, allow_mutations: false, allow_network: false, max_parse_retries: 0 }},
    }} }},
    mcp_servers: {{ fixture: {{
      transport: "stdio", effect: "read_only",
      command: {cmd_json},
    }} }},
  }};
}}
export async function run(ctx) {{
  const a = (await ctx.cmd.step_a(["seed"])).stdout.trim();
  const prompt = ctx.env.MODE === "miss" ? "ask-miss" : "ask-hit";
  const w = await ctx.agent.worker(prompt);
  return {{ a, w: w.text }};
}}
"#
        );
        std::fs::write(&script, js).unwrap();
        let guard = PidFileGuard::new(pid_file.clone(), &server);
        (script, spawns, calls, pid_file, guard)
    }

    fn write_scripted_tape(dir: &Path, name: &str, body: &Value) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, body.to_string()).unwrap();
        path
    }

    fn scripted_replies(dir: &Path, name: &str, msg: &str, answer: &str) -> PathBuf {
        write_scripted_tape(
            dir,
            name,
            &json!([
                {"content": "", "finish_reason": "tool_calls",
                 "tool_calls": [{"call_id": name, "fn_name": "mcp_fixture_echo", "fn_arguments": {"message": msg}}]},
                {"content": answer, "finish_reason": "stop"},
            ]),
        )
    }

    fn expected_mcp_lifecycle() -> Vec<(String, String)> {
        vec![
            ("mcp_server_starting".to_owned(), "fixture".to_owned()),
            ("mcp_server_handshaked".to_owned(), "fixture".to_owned()),
            ("mcp_server_shutting_down".to_owned(), "fixture".to_owned()),
            ("mcp_server_exited".to_owned(), "fixture".to_owned()),
        ]
    }

    fn assert_miss_resume_and_strict_replay(
        script: &Path,
        seed_tape: &Path,
        combined: &Path,
        miss_replies: &Path,
        logs: (&Path, &Path),
    ) {
        let (spawns, calls) = logs;
        let miss_out = run_orno_bounded(
            &[
                "run",
                script.to_str().unwrap(),
                "--resume",
                seed_tape.to_str().unwrap(),
                "--record",
                combined.to_str().unwrap(),
            ],
            &[
                ("MODE", "miss"),
                ("ORNO_TEST_LLM_TRANSPORT", "scripted"),
                ("ORNO_TEST_SCRIPTED_TAPE", miss_replies.to_str().unwrap()),
            ],
        );
        let miss_stream = stream(&miss_out);
        assert_eq!(
            miss_stream.last().unwrap()["event"]["output"],
            json!({"a": "seed", "w": "missed-answer"})
        );
        assert_eq!(read_lines(spawns).len(), 1);
        assert_eq!(read_lines(calls), ["echo:miss"]);
        assert_eq!(mcp_events(&miss_stream), expected_mcp_lifecycle());

        drop(std::fs::remove_file(spawns));
        drop(std::fs::remove_file(calls));
        let replay_out = run_orno_bounded(&["replay", combined.to_str().unwrap()], &[]);
        assert_eq!(stream(&replay_out), miss_stream);
        assert!(read_lines(spawns).is_empty(), "strict replay spawned MCP");
        assert!(read_lines(calls).is_empty());
    }

    #[test]
    fn cli_resume_defers_mcp_on_all_hit_and_activates_on_miss_with_combined_strict_replay() {
        let dir = tempfile::tempdir().unwrap();
        let (script, spawns, calls, pid_file, mut guard) = write_fixture_files(dir.path());
        let seed_tape = dir.path().join("seed.ndjson");
        let combined = dir.path().join("combined.ndjson");
        let rec_replies = scripted_replies(dir.path(), "rec.json", "rec", "recorded-answer");
        let miss_replies = scripted_replies(dir.path(), "miss.json", "miss", "missed-answer");
        let empty_replies = write_scripted_tape(dir.path(), "empty.json", &json!([]));

        let rec_out = run_orno_bounded(
            &[
                "run",
                script.to_str().unwrap(),
                "--record",
                seed_tape.to_str().unwrap(),
            ],
            &[
                ("MODE", "hit"),
                ("ORNO_TEST_LLM_TRANSPORT", "scripted"),
                ("ORNO_TEST_SCRIPTED_TAPE", rec_replies.to_str().unwrap()),
            ],
        );
        assert_eq!(
            stream(&rec_out).last().unwrap()["event"]["output"],
            json!({"a": "seed", "w": "recorded-answer"})
        );
        assert_eq!(read_lines(&spawns).len(), 1);
        assert_eq!(read_lines(&calls), ["echo:rec"]);

        drop(std::fs::remove_file(&spawns));
        drop(std::fs::remove_file(&calls));
        let hit_out = run_orno_bounded(
            &[
                "run",
                script.to_str().unwrap(),
                "--resume",
                seed_tape.to_str().unwrap(),
            ],
            &[
                ("MODE", "hit"),
                ("ORNO_TEST_LLM_TRANSPORT", "scripted"),
                ("ORNO_TEST_SCRIPTED_TAPE", empty_replies.to_str().unwrap()),
            ],
        );
        let hit_stream = stream(&hit_out);
        assert_eq!(
            hit_stream.last().unwrap()["event"]["output"],
            json!({"a": "seed", "w": "recorded-answer"})
        );
        assert!(read_lines(&spawns).is_empty(), "all-hit resume spawned MCP");
        assert!(read_lines(&calls).is_empty());
        assert!(mcp_events(&hit_stream).is_empty());

        assert_miss_resume_and_strict_replay(
            &script,
            &seed_tape,
            &combined,
            &miss_replies,
            (&spawns, &calls),
        );
        assert_all_pids_dead(&pid_file, &guard.script_marker, Duration::from_secs(3));
        guard.disarm();
    }
}
