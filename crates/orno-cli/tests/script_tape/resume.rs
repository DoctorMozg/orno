//! Resuming a run from its recording.

use super::*;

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
