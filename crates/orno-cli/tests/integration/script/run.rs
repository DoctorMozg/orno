//! Runs, their transcripts and parallel calls.

use super::*;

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
