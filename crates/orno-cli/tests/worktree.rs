//! `ctx.worktree.create` through the real binary: events, cleanup at run
//! end, and replay from a recording.

use std::path::{Path, PathBuf};

use assert_cmd::Command;
use serde_json::Value;

/// Provider key env vars stripped from every child, as in `script.rs`.
const PROVIDER_KEY_ENVS: [&str; 3] = ["OPENAI_API_KEY", "ANTHROPIC_API_KEY", "OPENROUTER_API_KEY"];

fn orno(cwd: &Path) -> Command {
    let mut cmd = Command::cargo_bin("orno").expect("orno binary should build");
    for name in PROVIDER_KEY_ENVS {
        cmd.env_remove(name);
    }
    cmd.current_dir(cwd);
    cmd
}

fn git(dir: &Path, args: &[&str]) -> String {
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .output()
        .expect("git runs");
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

/// A repository with one commit and a pipeline kept outside it.
struct Fixture {
    repo: tempfile::TempDir,
    scripts: tempfile::TempDir,
}

impl Fixture {
    fn new(run_body: &str) -> Self {
        let repo = tempfile::tempdir().expect("tempdir");
        git(repo.path(), &["init", "-q", "-b", "main"]);
        git(repo.path(), &["config", "user.name", "orno test"]);
        git(
            repo.path(),
            &["config", "user.email", "orno@example.invalid"],
        );
        git(repo.path(), &["config", "commit.gpgsign", "false"]);
        std::fs::write(repo.path().join("a.txt"), "one\n").expect("write");
        git(repo.path(), &["add", "a.txt"]);
        git(repo.path(), &["commit", "-q", "-m", "first"]);

        let scripts = tempfile::tempdir().expect("tempdir");
        let source = format!(
            r#"
export function plan() {{
  return {{
    budget: {{ max_agent_calls: 1, timeout_secs: 60 }},
    git: {{ repo: ".", max_worktrees: 2 }},
  }};
}}
export async function run(ctx) {{ {run_body} }}
"#
        );
        std::fs::write(scripts.path().join("pipeline.js"), source).expect("write script");
        Self { repo, scripts }
    }

    fn script(&self) -> PathBuf {
        self.scripts.path().join("pipeline.js")
    }

    fn git_dir(&self) -> PathBuf {
        self.repo
            .path()
            .canonicalize()
            .expect("repo path")
            .join(".git")
    }
}

fn events(stdout: &[u8]) -> Vec<Value> {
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

fn run_id(events: &[Value]) -> String {
    events[0]["event"]["run_id"]
        .as_str()
        .expect("run id")
        .to_string()
}

#[test]
fn a_successful_run_leaves_no_worktree_behind() {
    let fx = Fixture::new("return (await ctx.worktree.create({ name: \"t1\" })).branch;");

    let out = orno(fx.repo.path())
        .args(["run"])
        .arg(fx.script())
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();

    let stream = events(&out);
    let id = run_id(&stream);
    assert!(stream.iter().all(|e| e["schema_version"] == 7));
    let types: Vec<_> = stream
        .iter()
        .map(|e| e["event"]["type"].as_str().expect("type"))
        .collect();
    assert_eq!(
        types,
        [
            "run_started",
            "node_started",
            "worktree_created",
            "node_finished",
            "run_finished"
        ]
    );
    let finished = &stream[4]["event"];
    assert_eq!(finished["output"], format!("orno/{id}/t1"));
    assert!(finished.get("kept_worktrees").is_none());
    assert!(!fx.git_dir().join("orno-worktrees").join(&id).exists());
    assert_eq!(git(fx.repo.path(), &["branch", "--list", "orno/*"]), "");
}

#[test]
fn a_failed_run_keeps_the_worktree_and_says_where() {
    let fx =
        Fixture::new("await ctx.worktree.create({ name: \"t1\" }); throw new Error(\"boom\");");

    let out = orno(fx.repo.path())
        .args(["run"])
        .arg(fx.script())
        .assert()
        .failure()
        .get_output()
        .stdout
        .clone();

    let stream = events(&out);
    let id = run_id(&stream);
    let kept = fx.git_dir().join("orno-worktrees").join(&id).join("t1");
    let last = &stream.last().expect("events")["event"];
    assert_eq!(last["type"], "run_finished");
    assert_eq!(last["kept_worktrees"][0], kept.to_string_lossy().as_ref());
    assert!(kept.join("a.txt").is_file(), "the checkout is intact");
}

#[test]
fn replay_reproduces_the_stream_and_creates_nothing() {
    let fx = Fixture::new(
        "const w = await ctx.worktree.create({ name: \"t1\", base: \"main\" });\nreturn w.base_sha;",
    );
    let recording = fx.scripts.path().join("run.ndjson");
    let recorded = orno(fx.repo.path())
        .args(["run"])
        .arg(fx.script())
        .arg("--record")
        .arg(&recording)
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let original = events(&recorded);
    let id = run_id(&original);

    // Another directory with no repository: git has nothing to run against.
    let elsewhere = tempfile::tempdir().expect("tempdir");
    let replayed = orno(elsewhere.path())
        .args(["replay"])
        .arg(&recording)
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();

    assert_eq!(events(&replayed), original);
    assert!(!fx.git_dir().join("orno-worktrees").join(&id).exists());
    assert!(!elsewhere.path().join(".git").exists());
}
