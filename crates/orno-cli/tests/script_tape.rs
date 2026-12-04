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
    commands: {{
      echo: {{ argv: ["echo"] }},
      show: {{ argv: ["sh", "-c", "echo $TOKEN"], env: {{ TOKEN: secret("TOKEN") }} }},
    }},
  }};
}}
export async function run(ctx) {{ {run_body} }}
"#
        );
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
