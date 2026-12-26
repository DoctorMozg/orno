//! Recordings shared between the CLI and the SDKs.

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
        PLAN.replace("\"portable-demo\"", "\"placeholder-token\"")
            .replace(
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
