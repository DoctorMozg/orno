//! `ctx.worktree.create` through the real binary: events, cleanup at run
//! end, replay from a recording, and the `parallel-worktrees` example.

use std::path::{Path, PathBuf};

use assert_cmd::Command;
use serde_json::Value;

/// Provider key env vars stripped from every child, as in `script/main.rs`.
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

/// A repository on `main` with one commit.
fn init_repo() -> tempfile::TempDir {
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
    repo
}

/// A repository with one commit and a pipeline kept outside it.
struct Fixture {
    repo: tempfile::TempDir,
    scripts: tempfile::TempDir,
}

impl Fixture {
    fn new(run_body: &str) -> Self {
        let repo = init_repo();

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

const TARGET_POLICIES: [(&str, bool); 3] = [
    (
        r#"{ recognizers: [{ id: "path", kind: "regex", pattern: "/orno-worktrees/[^/]+/safe$", action: "redact" }] }"#,
        true,
    ),
    (
        r#"{ recognizers: [{ id: "branch", kind: "regex", pattern: "^orno/[^/]+/safe$", action: "block" }] }"#,
        true,
    ),
    ("false", false),
];

#[test]
fn derived_worktree_identity_is_checked_before_git_mutation() {
    for (policy, private) in TARGET_POLICIES {
        let fx = Fixture::new(
            r#"try { return (await ctx.worktree.create({ name: "safe" })).branch; }
                catch (err) { return err.kind; }"#,
        );
        let source = std::fs::read_to_string(fx.script()).unwrap();
        std::fs::write(
            fx.script(),
            source.replace(
                "git: {",
                &format!("middleware: {{ pii: {policy} }}, git: {{"),
            ),
        )
        .unwrap();
        let git_state = || {
            (
                git(fx.repo.path(), &["worktree", "list", "--porcelain"]),
                git(fx.repo.path(), &["show-ref"]),
                git(fx.repo.path(), &["status", "--porcelain"]),
            )
        };
        let before = git_state();
        let run = orno(fx.repo.path())
            .arg("run")
            .arg(fx.script())
            .assert()
            .success();
        let observed = events(&run.get_output().stdout);
        let kinds: Vec<_> = observed
            .iter()
            .map(|row| row["event"]["type"].as_str().unwrap())
            .collect();
        let output = &observed.last().unwrap()["event"]["output"];
        if private {
            assert_eq!(output, "privacy_blocked");
            assert_eq!(
                kinds,
                [
                    "run_started",
                    "node_started",
                    "node_finished",
                    "run_finished"
                ]
            );
            assert!(!fx.git_dir().join("orno-worktrees").exists());
        } else {
            assert_eq!(output, &format!("orno/{}/safe", run_id(&observed)));
            assert!(kinds.contains(&"worktree_created"));
        }
        assert_eq!(git_state(), before);
    }
}

#[test]
fn merge_step_omits_private_verify_stderr_on_the_cli() {
    const DIAGNOSTIC: &str = "cli-merge-private@example.invalid";
    let fx = Fixture::new("");
    std::fs::write(fx.repo.path().join("verify.txt"), DIAGNOSTIC).expect("write diagnostic");
    git(fx.repo.path(), &["add", "verify.txt"]);
    git(fx.repo.path(), &["commit", "-qm", "add verify fixture"]);
    let original = git(fx.repo.path(), &["rev-parse", "HEAD"]);
    git(fx.repo.path(), &["branch", "orno/integrate", &original]);
    std::fs::write(
        fx.script(),
        r#"
export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 30 },
    git: { repo: ".", max_worktrees: 1, merge_into: ["orno/*"] },
    middleware: { pii: { recognizers: [{ kind: "email", id: "contact", action: "redact" }] } },
    commands: {
      stage: { argv: ["sh", "-c", "printf staged > staged.txt"] },
      verify: { argv: ["sh", "-c", `
        test -f staged.txt &&
        test "$(git rev-parse --abbrev-ref HEAD)" = HEAD &&
        test -s verify.txt && cat verify.txt >&2 &&
        printf emitted > "$(git rev-parse --git-common-dir)/verify-emitted"
        exit 1
      `] },
    },
  };
}
export async function run(ctx) {
  const branch = await ctx.worktree.create({ name: "change" });
  const staged = await ctx.cmd.stage([], { workspace: branch });
  if (!staged.ok) throw new Error(staged.stderr);
  return await ctx.merge({ into: "orno/integrate", branches: [branch], verify: "verify" });
}
"#,
    )
    .expect("write pipeline");

    let run = orno(fx.repo.path())
        .timeout(std::time::Duration::from_secs(45))
        .env_remove("RUST_LOG")
        .args(["run", "--verbose"])
        .arg(fx.script())
        .assert()
        .success();
    assert_eq!(
        std::fs::read_to_string(fx.git_dir().join("verify-emitted"))
            .expect("verifier emitted text"),
        "emitted"
    );
    assert_eq!(
        git(fx.repo.path(), &["rev-parse", "refs/heads/orno/integrate"]),
        original
    );
    let stdout = &run.get_output().stdout;
    let stream = events(stdout);
    let steps: Vec<_> = stream
        .iter()
        .map(|row| &row["event"])
        .filter(|event| event["type"] == "merge_step")
        .collect();
    let [step] = steps.as_slice() else {
        panic!("expected one merge step: {steps:?}");
    };
    assert_eq!(step["node_id"], "merge#1");
    assert_eq!(step["status"], "verify_failed");
    assert_eq!(
        step["stderr_tail"],
        "[output omitted: incomplete git diagnostic]"
    );
    assert!(
        !std::str::from_utf8(stdout)
            .expect("NDJSON")
            .contains(DIAGNOSTIC)
    );
    let stderr = std::str::from_utf8(&run.get_output().stderr).expect("tracing stderr");
    assert!(!stderr.contains(DIAGNOSTIC));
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
    // Schema 10 changed these event shapes; the rest keep version 7.
    let v10 = [
        "run_started",
        "run_finished",
        "llm_request_started",
        "llm_response_received",
        "tool_call_recorded",
    ];
    for e in &stream {
        let expected = if v10.contains(&e["event"]["type"].as_str().expect("type")) {
            10
        } else {
            7
        };
        assert_eq!(e["schema_version"], expected, "{e}");
    }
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

/// One scripted turn that makes the coder write `path`, then one that ends it.
fn write_then_stop(path: &str, content: &str) -> [Value; 2] {
    [
        serde_json::json!({
            "content": "",
            "finish_reason": "tool_calls",
            "usage": null,
            "tool_calls": [{"call_id": "c1", "fn_name": "Write",
                "fn_arguments": {"path": path, "content": content}}]
        }),
        serde_json::json!({ "content": "wrote it", "finish_reason": "stop" }),
    ]
}

#[test]
fn parallel_worktrees_example_merges_every_branch_and_spares_the_checkout() {
    #[cfg(not(feature = "test-transport"))]
    panic!("this test needs the fake LLM transport: run with `--features test-transport`");

    let repo = init_repo();
    let head_before = git(repo.path(), &["rev-parse", "HEAD"]);
    let tape = tempfile::NamedTempFile::new().expect("tape file");
    // One model call at a time makes the shared tape's order the task order.
    let turns: Vec<Value> = [
        ("docs/notes/glossary.md", "glossary\n"),
        ("docs/notes/layout.md", "layout\n"),
        ("docs/notes/contributing.md", "contributing\n"),
    ]
    .into_iter()
    .flat_map(|(path, content)| write_then_stop(path, content))
    .collect();
    std::fs::write(tape.path(), Value::Array(turns).to_string()).expect("write tape");
    let example =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/parallel-worktrees/pipeline.js");

    let out = orno(repo.path())
        .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", tape.path())
        .args(["run", "--max-parallel", "1"])
        .arg(&example)
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();

    let stream = events(&out);
    let id = run_id(&stream);
    let finished = &stream.last().expect("events")["event"];
    assert_eq!(finished["ok"], true, "{finished}");
    assert!(finished.get("kept_worktrees").is_none());
    let into = format!("orno/integrate-{id}");
    assert_eq!(finished["output"]["into"], into.as_str());
    let statuses: Vec<_> = finished["output"]["results"]
        .as_array()
        .expect("results")
        .iter()
        .map(|r| {
            (
                r["name"].as_str().expect("name"),
                r["status"].as_str().expect("status"),
            )
        })
        .collect();
    assert_eq!(
        statuses,
        [
            ("glossary", "merged"),
            ("layout", "merged"),
            ("contributing", "merged")
        ]
    );

    for file in ["glossary", "layout", "contributing"] {
        let blob = format!("{into}:docs/notes/{file}.md");
        assert_eq!(git(repo.path(), &["show", &blob]), file);
    }
    // Only the integration branch survives; the task branches are gone.
    assert_eq!(
        git(
            repo.path(),
            &["branch", "--list", "orno/*", "--format=%(refname:short)"]
        ),
        into
    );
    assert!(!repo.path().join(".git/orno-worktrees").join(&id).exists());
    // The checkout it was started from is untouched.
    assert_eq!(git(repo.path(), &["rev-parse", "HEAD"]), head_before);
    assert_eq!(git(repo.path(), &["branch", "--show-current"]), "main");
    assert_eq!(git(repo.path(), &["status", "--porcelain"]), "");
    assert!(!repo.path().join("docs").exists());
}

#[cfg(target_os = "linux")]
#[test]
fn cli_workspace_command_leaves_a_read_only_tracked_file_unchanged() {
    let fx = Fixture::new("");
    std::fs::write(
        fx.script(),
        r#"
export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 2, timeout_secs: 30 },
    git: { repo: ".", max_worktrees: 1 },
    commands: {
      check: {
        argv: ["sh", "-c", "test \"$(cat a.txt)\" = one || exit 2; (printf changed > a.txt) 2>/dev/null && echo wrote || echo refused"],
        sandbox: { ro: [], rw: [], network: false },
      },
      read: { argv: ["cat", "a.txt"] },
    },
  };
}
export async function run(ctx) {
  const workspace = await ctx.worktree.create({ name: "read-only" });
  const check = await ctx.cmd.check([], { workspace });
  const read = await ctx.cmd.read([], { workspace });
  return [check.exit_code, check.stdout, read.stdout];
}
"#,
    )
    .expect("write probe");

    let output = orno(fx.repo.path())
        .arg("run")
        .arg(fx.script())
        .output()
        .expect("run");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let events = events(&output.stdout);
    assert_eq!(
        events.last().expect("run_finished")["event"]["output"],
        serde_json::json!([0, "refused\n", "one\n"])
    );
    assert_eq!(
        std::fs::read_to_string(fx.repo.path().join("a.txt")).expect("checkout sentinel"),
        "one\n"
    );
}

fn missing_target_verify_fixture(diagnostic: &str) -> (Fixture, String, String) {
    let fx = Fixture::new("");

    let repo = fx.repo.path();
    std::fs::write(repo.join("verify.txt"), diagnostic).expect("write diagnostic fixture");
    git(repo, &["add", "verify.txt"]);
    git(repo, &["commit", "-qm", "workspace diagnostic"]);
    git(repo, &["branch", "workspace-base"]);
    let base = git(repo, &["rev-parse", "workspace-base"]);
    git(
        repo,
        &["commit", "-q", "--allow-empty", "-m", "checkout-only"],
    );
    let checkout = git(repo, &["rev-parse", "HEAD"]);
    assert_ne!(base, checkout);
    std::fs::write(
        fx.script(),
        r#"
export function plan() {
  return {
    budget: { max_agent_calls: 1, timeout_secs: 30 },
    git: { repo: ".", max_worktrees: 1, merge_into: ["orno/*"] },
    middleware: { pii: { recognizers: [{ kind: "email", id: "contact", action: "redact" }] } },
    commands: {
      edit: { argv: ["sh", "-c", "echo change > change.txt"] },
      verify: { argv: ["sh", "-c", `
        test -e change.txt &&
        test "$(git rev-parse --abbrev-ref HEAD)" = HEAD &&
        test -s verify.txt && cat verify.txt >&2 &&
        echo emitted > "$(git rev-parse --git-common-dir)/verify-emitted"
        exit 1
      `] },
    },
  };
}
export async function run(ctx) {
  const workspace = await ctx.worktree.create({ name: "topic", base: "workspace-base" });
  const edit = await ctx.cmd.edit([], { workspace });
  if (!edit.ok) throw new Error(edit.stderr);
  return await ctx.merge({ into: "orno/land", branches: [workspace], verify: "verify" });
}
"#,
    )
    .expect("write pipeline");
    (fx, base, checkout)
}

#[test]
fn merge_verify_failure_leaves_a_missing_target_absent_in_cli_events_and_git() {
    const PRIVATE_CONTACT: &str = "merge-cli-fixture@example.invalid";
    const PROTECTED_DIAGNOSTIC: &str = "[output omitted: incomplete git diagnostic]";

    let (fx, base, checkout) = missing_target_verify_fixture(PRIVATE_CONTACT);
    let repo = fx.repo.path();
    let output = orno(repo)
        .timeout(std::time::Duration::from_secs(45))
        .env_remove("RUST_LOG")
        .args(["run", "--verbose"])
        .arg(fx.script())
        .output()
        .expect("run pipeline");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        std::fs::read_to_string(fx.git_dir().join("verify-emitted"))
            .expect("verifier acknowledgement"),
        "emitted\n"
    );
    let stream = events(&output.stdout);
    let step = &stream
        .iter()
        .find(|envelope| envelope["event"]["type"] == "merge_step")
        .expect("merge step")["event"];
    assert_eq!(step["node_id"], "merge#1");
    assert_eq!(step["status"], "verify_failed");
    assert_eq!(step["stderr_tail"], PROTECTED_DIAGNOSTIC);
    let finished = &stream.last().expect("run finished")["event"];
    assert_eq!(finished["type"], "run_finished");
    assert_eq!(finished["ok"], true);
    assert_eq!(finished["output"]["head_sha"], base);
    assert_eq!(
        finished["output"]["results"][0]["stderr_tail"],
        PROTECTED_DIAGNOSTIC
    );
    assert!(
        !String::from_utf8_lossy(&output.stdout).contains(PRIVATE_CONTACT),
        "the unreleased diagnostic reached the event stream"
    );
    assert!(
        !String::from_utf8_lossy(&output.stderr).contains(PRIVATE_CONTACT),
        "the unreleased diagnostic reached tracing stderr"
    );
    assert_eq!(git(repo, &["branch", "--list", "orno/land"]), "");
    assert_eq!(git(repo, &["rev-parse", "HEAD"]), checkout);
}
