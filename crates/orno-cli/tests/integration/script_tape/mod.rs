//! `orno run --record` / `--resume` and `orno replay` on JS pipelines.

mod call_privacy;
#[cfg(all(unix, feature = "test-transport"))]
mod deferred_mcp;
#[cfg(unix)]
mod interruption;
// One spy command, so every live effect lands in `spy.log` and replay can prove it ran none.
#[cfg(unix)]
mod portable;
#[cfg(unix)]
mod privacy;
mod recording;
mod replay;
mod resume;

use assert_cmd::Command;
use predicates::str::contains;
use serde_json::Value;

/// Provider key env vars stripped from every child, as in `script/main.rs`.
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
    commands: {{
      echo: {{ argv: ["echo"] }},
      show: {{ argv: ["sh", "-c", "echo $TOKEN"], env: {{ TOKEN: secret("TOKEN") }} }},
    }},
  }};
}}
export async function run(ctx) {{ {run_body} }}
"#
        );
        Self::from_source(&source)
    }

    fn from_source(source: &str) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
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
