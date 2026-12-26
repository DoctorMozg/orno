//! Privacy checks on calls, live and replayed.

use super::*;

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
