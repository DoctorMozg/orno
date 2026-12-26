//! Disposable CLI configuration and deterministic local tools.

use std::env;
use std::ffi::OsStr;
use std::fs;
use std::net::TcpListener;
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{PathBuf, absolute};
use std::process::Command;

use serde_json::{Value, json};

use super::super::{
    ASSERTION, HUNK, LOCATION, MCP_VALUE, MODEL, RESULT_PII, RESULT_SAFE, SECRET, SUPPRESSED_PII,
};
use super::{Case, Fault, INPUT_PII, INPUT_SAFE, Mode, REJECTED, SEED, Workload};

pub(super) const DIFF_CONTEXT: &str =
    "unchanged ledger configuration for this synthetic pull request";

pub(super) struct Fixture {
    dir: tempfile::TempDir,
}

impl Fixture {
    pub(super) fn new(case: Case) -> Self {
        let fixture = Self {
            dir: tempfile::tempdir().expect("create isolated fixture directory"),
        };
        fs::write(
            fixture.path("labels.json"),
            json!({
                "seed":SEED,"assertion":ASSERTION,"location":LOCATION,
                "mcp_value":MCP_VALUE,"result_pii":RESULT_PII,"result_safe":RESULT_SAFE,
                "overflow_pii":SUPPRESSED_PII,"suppressed":case.fault==Fault::Suppressed,
            })
            .to_string(),
        )
        .expect("write labeled synthetic sources");
        match case.workload {
            Workload::Logs => fixture.install("cargo"),
            Workload::Diff => {
                fixture.prepare_git_diff();
                fixture.install("git");
            },
            Workload::Mcp => fixture.install("mcp.py"),
        }
        fixture
    }

    pub(super) fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    pub(super) fn read(&self, name: &str) -> String {
        fs::read_to_string(self.path(name)).unwrap_or_else(|error| panic!("read {name}: {error}"))
    }

    pub(super) fn values(&self, name: &str) -> Vec<Value> {
        if self.path(name).exists() {
            super::parse_lines(&self.read(name)).collect()
        } else {
            Vec::new()
        }
    }

    pub(super) fn command_invocations(&self) -> usize {
        if self.path("command-count").exists() {
            self.read("command-count").lines().count()
        } else {
            0
        }
    }

    fn install(&self, name: &str) {
        let path = self.path(name);
        fs::write(&path, include_bytes!("workload.py")).expect("install fixture program");
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))
            .expect("make fixture executable");
    }

    fn prepare_git_diff(&self) {
        let original = env::var_os("PATH").expect("fixture requires PATH with Git");
        let git = env::split_paths(&original)
            .map(|dir| dir.join("git"))
            .find(|path| {
                path.metadata().is_ok_and(|metadata| {
                    metadata.is_file() && metadata.permissions().mode() & 0o111 != 0
                })
            })
            .expect("find real Git before installing fixture");
        let git = absolute(git).expect("make real Git path absolute");
        // An interpreter shim can reorder PATH after the fixture starts.
        fs::write(self.path("real-git"), git.as_os_str().as_bytes())
            .expect("record real Git for the fixture");
        let run = |args: &[&str]| {
            let output = self
                .command(&git, false)
                .args(args)
                .output()
                .expect("execute fixture Git");
            assert!(
                output.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        };
        run(&["init", "--quiet", "--template="]);
        run(&["config", "diff.context", "40"]);
        let context = format!("{DIFF_CONTEXT}\n").repeat(30);
        let before = format!("{context}balance = 0\n{context}");
        fs::write(self.path("ledger.txt"), before).expect("write baseline diff");
        run(&["add", "--", "ledger.txt"]);
        let balance = HUNK.strip_prefix('+').expect("added diff line");
        let after = format!("{context}{balance}\ncontact {RESULT_PII}\n{RESULT_SAFE}\n{context}");
        fs::write(self.path("ledger.txt"), after).expect("write changed diff");
    }

    pub(super) fn cli(&self) -> Command {
        self.command(env!("CARGO_BIN_EXE_orno"), true)
    }

    fn command(&self, program: impl AsRef<OsStr>, use_fixtures: bool) -> Command {
        let original = env::var_os("PATH").expect("fixture requires PATH with git and python3");
        let path = if use_fixtures {
            env::join_paths(
                std::iter::once(self.dir.path().to_path_buf()).chain(env::split_paths(&original)),
            )
            .expect("fixture search PATH")
        } else {
            original
        };
        let mut command = Command::new(program);
        command
            .env_clear()
            .current_dir(self.dir.path())
            .env("HOME", self.dir.path())
            .env("PATH", path)
            .env("LC_ALL", "C")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("BENCH_LABEL", format!("seed-{SEED}"))
            .env("NO_PROXY", "127.0.0.1")
            .env("RUST_LOG", "orno_core=debug,orno=debug");
        command
    }

    pub(super) fn write_pipeline(&self, case: Case, listener: &TcpListener, replay: bool) {
        let mut spec = json!({
            "budget":{"max_agent_calls":1,"timeout_secs":15},
            "agents":{"review":{
                "model":MODEL,"provider":"openai",
                "base_url":format!("http://{}/v1", listener.local_addr().expect("loopback endpoint")),
                "headers":{"authorization":"Bearer bench-loopback","x-benchmark-credential":SECRET},
                "system":"Grade the seeded workload using the available result.",
                "allowed_tools": if case.workload == Workload::Mcp { ["mcp.fixture.*"] } else { ["Bash"] },
                "price":{"input_usd_per_mtok":2,"output_usd_per_mtok":4},
                "policy":{"max_iterations":4,"max_total_tokens":200_000,"max_tool_calls":3,
                    "max_subagent_depth":0,"allow_mutations":true,"allow_network":true,
                    "max_tool_output_bytes":300_000,"max_parse_retries":0}
            }}
        });
        if replay {
            spec["budget"]["max_total_tokens"] = json!(100);
        }
        if case.workload == Workload::Mcp {
            spec["mcp_servers"] =
                json!({"fixture":{"transport":"stdio","command":["python3",self.path("mcp.py")]}});
        }
        if case.mode != Mode::Baseline {
            spec["middleware"] = middleware(case);
        }
        fs::write(
            self.path("pipeline.js"),
            format!(
                r#"export const env = ["BENCH_LABEL"];
export function plan(ctx) {{
    if (ctx.env.BENCH_LABEL !== "seed-{SEED}") throw new Error("wrong fixture seed");
    return {spec};
}}
export async function run(ctx) {{
    console.info("credential {SECRET}");
    const result = await ctx.agent.review(`Grade {label} {INPUT_SAFE} {INPUT_PII}`);
    if (result.text === "{REJECTED}") throw new Error("{REJECTED}");
    return {{text: result.text, usage: result.usage}};
}}
"#,
                label = case.workload.name(),
            ),
        )
        .expect("write the real CLI pipeline");
    }
}

fn middleware(case: Case) -> Value {
    let mut toggles = json!({});
    for mode in [Mode::CommandFilter, Mode::Compression, Mode::CacheTelemetry] {
        if case.mode.includes(mode) {
            toggles[mode.name()] = json!({});
        }
    }
    if case.mode.includes(Mode::ContextBudget) {
        toggles["context_budget"] = json!({"window_tokens":80_000,"completion_reserve":128});
        if case.workload == Workload::Mcp {
            toggles["context_budget"]["tools"] = json!(["mcp.fixture.lookup"]);
        }
    }
    if case.mode.private() {
        let mut rules = vec![json!({"id":"email","kind":"email","action":"redact"})];
        if case.fault == Fault::MissingSafeLabel {
            rules.push(
                json!({"id":"overbroad","kind":"regex","action":"redact","pattern":RESULT_SAFE}),
            );
        }
        toggles["pii"] = json!({"recognizers":rules});
    }
    toggles
}

#[test]
fn git_fixture_uses_the_original_executable_after_path_reordering() {
    let fixture = Fixture::new(Case::matrix(Workload::Diff, Mode::Baseline));
    let interpreter = tempfile::tempdir().expect("create interpreter directory");
    let shadow = tempfile::tempdir().expect("create shadow directory");
    let fake_git = shadow.path().join("git");
    fs::write(&fake_git, "#!/bin/sh\necho unexpected-git\n").expect("write shadow Git");
    fs::set_permissions(&fake_git, fs::Permissions::from_mode(0o700)).expect("make Git executable");
    let original = env::var_os("PATH").expect("fixture requires PATH");
    let reordered = env::join_paths(
        [
            interpreter.path().to_path_buf(),
            shadow.path().to_path_buf(),
        ]
        .into_iter()
        .chain(env::split_paths(&original)),
    )
    .expect("make reordered search PATH");
    let output = fixture
        .command("python3", false)
        .env("PATH", reordered)
        .arg(fixture.path("git"))
        .arg("diff")
        .output()
        .expect("run Git fixture after interpreter PATH changes");
    assert!(output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .any(|line| line == HUNK)
    );
    assert_eq!(fixture.command_invocations(), 1);
}
