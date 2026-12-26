//! Replays of a script that did or did not change.

#[cfg(target_os = "linux")]
use rustix::fs::inotify::{self, CreateFlags, ReadFlags, WatchFlags};

use super::*;

const REPLAY_ORIGINAL: &str = r#"
            export function plan() { return { budget: { max_agent_calls: 1, timeout_secs: 5 } }; }
            export function run() { return { message: "café" }; }
        "#;
const REPLAY_REPLACEMENT: &str = concat!(
    "import { file } from \"orno\";\r\n",
    "const café = Number(file(\"evaluation-marker.txt\"));\r\n",
    "export function plan() {\r\n",
    "    return { budget: { max_agent_calls: café, timeout_secs: 5 } };\r\n",
    "}\r\n",
    "export function run() {}\r\n",
);

fn recorded_replay_fixture() -> (tempfile::TempDir, std::path::PathBuf) {
    let (dir, path) = write_script("pipeline.js", REPLAY_ORIGINAL);
    record_fixture(dir.path(), &path);
    (dir, path)
}

fn replay_fixture(dir: &std::path::Path) -> Command {
    let mut cmd = orno();
    cmd.arg("replay")
        .arg(dir.join("recording.ndjson"))
        .timeout(std::time::Duration::from_secs(5));
    cmd
}

#[test]
fn replay_unchanged_entry_emits_the_recorded_output() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("pipeline.js");
    let nested = dir.path().join("nested.js");
    let argv = serde_json::json!([assert_cmd::cargo::cargo_bin!("orno"), "plan", nested]);
    std::fs::write(
        &path,
        format!(
            r"
            export function plan() {{
                return {{
                    budget: {{ max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 5 }},
                    commands: {{ nested: {{ argv: {argv} }} }},
                }};
            }}
            export async function run(ctx) {{
                const result = await ctx.cmd.nested();
                return JSON.parse(result.stdout).budget.max_agent_calls;
            }}
        "
        ),
    )
    .expect("write pipeline");
    let write_nested_plan = |max_agent_calls: u32| {
        std::fs::write(
            &nested,
            format!(
                "export function plan() {{ return {{ budget: {{ max_agent_calls: {max_agent_calls}, \
                 timeout_secs: 5 }} }}; }}\nexport function run() {{}}\n"
            ),
        )
        .expect("write nested pipeline");
    };
    write_nested_plan(3);
    let recorded = record_fixture(dir.path(), &path);
    assert_eq!(
        last_event(&envelopes(&recorded.get_output().stdout))["output"],
        3
    );

    write_nested_plan(7);
    let live = run_fixture(&path).assert().success();
    assert_eq!(
        last_event(&envelopes(&live.get_output().stdout))["output"],
        7
    );

    let replay = replay_fixture(dir.path()).assert().success();
    let stream = envelopes(&replay.get_output().stdout);
    let end = last_event(&stream);
    assert_eq!(end["type"], "run_finished");
    assert_eq!(end["ok"], true);
    assert_eq!(end["output"], 3);
}

#[test]
fn replay_reports_exact_changed_entry_digests_before_evaluation() {
    let (dir, path) = recorded_replay_fixture();
    std::fs::write(&path, REPLAY_REPLACEMENT).expect("replace entry with distinct raw bytes");
    let marker = dir.path().join("evaluation-marker.txt");
    let marker_value = 37;
    std::fs::write(&marker, marker_value.to_string()).expect("write evaluation marker");
    let recorded = "c6a3991901b07b61501d8148e460bc7bb9508c73f135ef3cf0a7536424ca1e3e";
    let found = "da0a59bd180261695e5085f5021a6941aad2610eaf44c4797bab20431cfc66bc";

    #[cfg(target_os = "linux")]
    let mut buffer = [std::mem::MaybeUninit::uninit(); 128];
    #[cfg(target_os = "linux")]
    let (mut opens, watch) = {
        let fd = inotify::init(CreateFlags::NONBLOCK | CreateFlags::CLOEXEC)
            .expect("create file-open watch");
        let watch = inotify::add_watch(&fd, &marker, WatchFlags::OPEN)
            .expect("watch the evaluation marker for opens");
        (inotify::Reader::new(fd, &mut buffer), watch)
    };

    replay_fixture(dir.path())
        .assert()
        .code(1)
        .stdout("")
        .stderr(contains(format!(
            "`{}` changed since it was recorded (recorded {recorded}, found {found}); \
             replay the recording with the script it was made from, or use `orno run --resume`",
            path.display()
        )));

    #[cfg(target_os = "linux")]
    {
        let observed = opens.next();
        assert!(
            matches!(observed, Err(rustix::io::Errno::AGAIN)),
            "expected no marker open during replay, got {observed:?}"
        );
    }

    let direct = orno()
        .arg("plan")
        .arg(&path)
        .timeout(std::time::Duration::from_secs(5))
        .assert()
        .success();
    let spec: Value = serde_json::from_slice(&direct.get_output().stdout).expect("direct plan");
    assert_eq!(spec["budget"]["max_agent_calls"], marker_value);

    #[cfg(target_os = "linux")]
    {
        let opened = opens.next().expect("direct evaluation opened the marker");
        assert!(
            opened.wd() == watch && opened.events().contains(ReadFlags::OPEN),
            "expected the evaluation marker open event, got {opened:?}"
        );
    }
}

#[test]
fn replay_rejects_directory_entry_before_emitting_events() {
    let (dir, path) = recorded_replay_fixture();
    std::fs::remove_file(&path).expect("remove recorded entry");
    std::fs::create_dir(&path).expect("replace entry with directory");

    let replay = replay_fixture(dir.path())
        .assert()
        .code(1)
        .stdout("")
        .stderr(contains(path.to_string_lossy().as_ref()))
        .stderr(contains("changed since it was recorded").not());
    if cfg!(unix) {
        replay.stderr(contains("not a regular file"));
    }
}

#[test]
fn replay_rejects_oversize_entry_before_emitting_events() {
    let (dir, path) = recorded_replay_fixture();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .expect("open recorded entry")
        .set_len(4 * 1024 * 1024 + 1)
        .expect("grow entry past the size limit");

    replay_fixture(dir.path())
        .assert()
        .code(1)
        .stdout("")
        .stderr(contains(path.to_string_lossy().as_ref()))
        .stderr(contains("over the 4194304-byte limit"))
        .stderr(contains("changed since it was recorded").not());
}
