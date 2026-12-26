//! What a recording holds, and where it may be written.

use super::*;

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
