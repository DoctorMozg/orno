//! Opt-in behavior at the production CLI, transport, and tool boundaries.

mod agent_boundary;
#[cfg(unix)]
mod bash_output;
mod cache;
#[cfg(unix)]
mod compression;
mod context_budget;
#[cfg(unix)]
mod mcp_diagnostics;
#[cfg(unix)]
mod mcp_replies;
#[cfg(unix)]
mod mcp_server;
mod policy_scope;
mod provider_egress;
mod respond;
#[cfg(unix)]
mod summary;
mod tool_arguments;
mod upstream;

use std::collections::BTreeMap;
use std::path::Path;
use std::thread;
use std::time::Duration;

use assert_cmd::Command;
use serde_json::{Value, json};

use upstream::{Upstream, UpstreamRequest, response, text, tool, tool_call};

#[cfg(unix)]
use mcp_server::{MCP_HEARTBEAT, MCP_NOVEL_LINE, mcp_plan};

const MODEL: &str = "gpt-5-mini";
const PROVIDER_KEY: &str = "fixture-key";
#[cfg(unix)]
const FIXTURE_SECRET: &str = "ORNO_SYNTHETIC_SECRET_Q7B9K2";
const DEFAULT_TASK: &str = "Synthetic task safe@example.test";
const SHORT_TIMEOUT: Duration = Duration::from_secs(15);
// Leave room for the complete sibling and the Bash headers around a full prefix.
const SPLIT_PIPE_RENDER_CAP: u32 = 264_000;

fn spec(url: &str, tools: &[&str]) -> Value {
    json!({
        "budget":{"max_agent_calls":1,"timeout_secs":10},
        "agents":{"a":{
            "model":MODEL,"provider":"openai","base_url":url,
            "headers":{"authorization":format!("Bearer {PROVIDER_KEY}")},
            "system":"Synthetic runtime fixture.",
            "allowed_tools":tools,
            "policy":{
                "max_iterations":5,"max_total_tokens":8192,"max_tool_calls":6,
                "max_subagent_depth":0,"allow_mutations":true,"allow_network":true,
                "max_parse_retries":0
            }
        }}
    })
}

fn context(window_tokens: u64, completion_reserve: u64) -> Value {
    json!({"window_tokens":window_tokens,"completion_reserve":completion_reserve})
}

fn email_pii() -> Value {
    json!({"recognizers":[{"id":"synthetic_email","kind":"email","action":"redact"}]})
}

struct Run {
    status: std::process::ExitStatus,
    stdout: String,
    stderr: String,
    envelopes: Vec<Value>,
    request_lines: Vec<String>,
    requests: Vec<Value>,
    request_bodies: Vec<String>,
    request_headers: Vec<BTreeMap<String, Vec<String>>>,
}

impl Run {
    fn from_output(output: std::process::Output, captured: Vec<UpstreamRequest>) -> Self {
        let request_lines = captured
            .iter()
            .map(|request| request.line.clone())
            .collect();
        let (request_bodies, request_headers): (Vec<_>, Vec<_>) = captured
            .into_iter()
            .map(|request| (request.body, request.headers))
            .unzip();
        let requests = request_bodies
            .iter()
            .map(|body| {
                if body.is_empty() {
                    Value::Null
                } else {
                    serde_json::from_str(body).expect("provider request is JSON")
                }
            })
            .collect();
        let stdout = String::from_utf8(output.stdout).unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        let envelopes = stdout
            .lines()
            .map(|line| serde_json::from_str(line).expect("event stream is NDJSON"))
            .collect();
        Self {
            status: output.status,
            stdout,
            stderr,
            envelopes,
            request_lines,
            requests,
            request_bodies,
            request_headers,
        }
    }

    fn require_success(&self) {
        assert!(
            self.status.success(),
            "stdout={}\nstderr={}",
            self.stdout,
            self.stderr
        );
    }

    fn events(&self, kind: &str) -> Vec<&Value> {
        self.envelopes
            .iter()
            .map(|envelope| &envelope["event"])
            .filter(|event| event["type"] == kind)
            .collect()
    }

    fn llm_lifecycle(&self) -> Vec<&Value> {
        self.envelopes
            .iter()
            .map(|envelope| &envelope["event"])
            .filter(|event| {
                matches!(
                    event["type"].as_str(),
                    Some("llm_request_started" | "llm_response_received" | "llm_request_failed")
                )
            })
            .collect()
    }

    fn output(&self) -> &Value {
        &self.events("run_finished")[0]["output"]
    }

    fn require_privacy_failure(&self) {
        assert!(!self.status.success());
        let finished = self
            .envelopes
            .iter()
            .find(|envelope| envelope["event"]["type"] == "node_finished")
            .expect("privacy refusal finishes the node");
        assert_eq!(finished["event"]["failure"]["kind"], "privacy_blocked");
        assert_eq!(finished["schema_version"], 8);
    }

    fn excludes(&self, canaries: &[&str]) {
        let provider = serde_json::to_string(&self.requests).unwrap();
        for canary in canaries {
            assert!(!self.stdout.contains(canary), "event leaked {canary}");
            assert!(!self.stderr.contains(canary), "diagnostic leaked {canary}");
            assert!(
                !provider.contains(canary)
                    && self
                        .request_bodies
                        .iter()
                        .all(|body| !body.contains(canary)),
                "provider request leaked {canary}"
            );
        }
    }
}

fn run(upstream: Upstream, spec: &Value, replies: Vec<Value>, cwd: &Path) -> Run {
    run_with_options(upstream, spec, replies, cwd, RunOptions::default())
}

#[derive(Clone, Copy)]
struct RunOptions<'a> {
    task: &'a str,
    excerpt_bytes: u32,
    fixture_path: Option<&'a Path>,
    script_dir: Option<&'a Path>,
    trace_filter: &'a str,
    ollama_host: Option<&'a str>,
    declared_secret: Option<&'a str>,
}

impl Default for RunOptions<'_> {
    fn default() -> Self {
        Self {
            task: DEFAULT_TASK,
            excerpt_bytes: SPLIT_PIPE_RENDER_CAP,
            fixture_path: None,
            script_dir: None,
            trace_filter: "orno_core=trace,orno=trace",
            ollama_host: None,
            declared_secret: None,
        }
    }
}

fn run_with_options(
    upstream: Upstream,
    spec: &Value,
    replies: Vec<Value>,
    cwd: &Path,
    options: RunOptions<'_>,
) -> Run {
    let file = options.script_dir.unwrap_or(cwd).join("pipeline.js");
    let task = json!(options.task);
    let secrets = if options.declared_secret.is_some() {
        r#"export const secrets = ["ORNO_ROUTE_FIXTURE_SECRET"];"#
    } else {
        ""
    };
    std::fs::write(
        &file,
        format!(
            r"{secrets}
export function plan() {{ return {spec}; }}
export async function run(ctx) {{
  const r = await ctx.agent.a({task});
  return {{
    text: r.text, json: r.json, state: r.state,
    usage: r.usage
  }};
}}",
        ),
    )
    .unwrap();
    let (stop, done) = std::sync::mpsc::channel();
    let server = thread::spawn(move || upstream.serve(replies, &done));
    let mut command = Command::cargo_bin("orno").unwrap();
    if let Some(path) = options.fixture_path {
        command.env("PATH", path);
    }
    if let Some(host) = options.ollama_host {
        command.env("OLLAMA_HOST", host);
    }
    if let Some(secret) = options.declared_secret {
        command.env("ORNO_ROUTE_FIXTURE_SECRET", secret);
    }
    let output = command
        .current_dir(cwd)
        .args([
            "run",
            "--stderr-tail-bytes",
            &options.excerpt_bytes.to_string(),
        ])
        .arg(file)
        .env_remove("ORNO_TEST_LLM_TRANSPORT")
        .env_remove("OPENAI_API_KEY")
        .env_remove("OPENROUTER_API_KEY")
        .env("NO_PROXY", "127.0.0.1")
        .env("no_proxy", "127.0.0.1")
        .env("RUST_LOG", options.trace_filter)
        .timeout(SHORT_TIMEOUT)
        .output();
    drop(stop);
    Run::from_output(
        output.expect("execute CLI"),
        server.join().expect("fixture server completed"),
    )
}

fn model_input_tokens(request: &Value) -> u64 {
    let mut projection = json!({"messages":request["messages"]});
    if let Some(tools) = request
        .get("tools")
        .filter(|tools| tools.as_array().is_some_and(|tools| !tools.is_empty()))
    {
        projection["tools"] = tools.clone();
    }
    serde_json::to_vec(&projection).unwrap().len().div_ceil(4) as u64
}

fn provider_cap(request: &Value) -> u64 {
    request["max_completion_tokens"]
        .as_u64()
        .expect("GPT-5 completion limit is present on the wire")
}

fn assert_provider_cap(request: &Value, expected: u64, window: u64) {
    let cap = provider_cap(request);
    assert!(request.get("max_tokens").is_none(), "wrong dialect field");
    assert_eq!(cap, expected);
    assert!(model_input_tokens(request) + cap <= window);
}

fn tool_result<'a>(request: &'a Value, call_id: &str) -> &'a str {
    request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|msg| msg["role"] == "tool" && msg["tool_call_id"] == call_id)
        .expect("paired tool result")["content"]
        .as_str()
        .unwrap()
}

#[cfg(unix)]
fn tool_history_wire_order(request: &Value) -> Vec<(&str, &str)> {
    request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| match message["role"].as_str()? {
            "assistant" => {
                let calls = message.get("tool_calls")?.as_array().unwrap();
                assert_eq!(calls.len(), 1, "the fixture creates one call per turn");
                Some(("call", calls[0]["id"].as_str().unwrap()))
            },
            "tool" => Some(("result", message["tool_call_id"].as_str().unwrap())),
            _ => None,
        })
        .collect()
}

fn marker_command(marker: &Path) -> Value {
    json!({"command":format!(": > '{}'", marker.display())})
}

fn missing_respond_fixture(url: &str) -> (Value, Vec<Value>) {
    let mut plan = spec(url, &[]);
    plan["agents"]["a"]["output_schema"] =
        json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"]});
    plan["agents"]["a"]["policy"]["max_parse_retries"] = json!(1);
    let replies = vec![
        text("text that needs correction success-text@example.test", 4, 2),
        tool(
            "respond-fixed",
            "Respond",
            &json!({"answer":"output@example.test"}),
        ),
    ];
    (plan, replies)
}

#[cfg(unix)]
fn assert_only_respond_advertised(requests: &[Value]) {
    for request in requests {
        let tools = request["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 1, "only the mandatory Respond is offered");
        assert_eq!(tools[0]["function"]["name"], "Respond");
        assert_eq!(
            tools[0]["function"]["parameters"],
            json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"]})
        );
    }
}

/// Event types whose shape changed in events schema 10.
const V10_EVENTS: [&str; 5] = [
    "run_started",
    "run_finished",
    "llm_request_started",
    "llm_response_received",
    "tool_call_recorded",
];

#[cfg(unix)]
const CONTEXT_HISTORY_RESERVE: u64 = 45;

#[cfg(unix)]
fn context_history_fixture(
    dir: &Path,
    window: u64,
    summary_history_cap: Option<u32>,
    pii: Option<Value>,
) -> Run {
    let upstream = Upstream::start();
    let mut plan = mcp_plan(&upstream.url, dir, "repeat");
    plan["middleware"]["context_budget"] = context(window, CONTEXT_HISTORY_RESERVE);
    if let Some(pii) = pii {
        plan["middleware"]["pii"] = pii;
    }
    let mut responses = vec![
        tool("old", "mcp_fake_echo", &json!({"message":"first"})),
        tool("new", "mcp_fake_echo", &json!({"message":"second"})),
    ];
    if let Some(cap) = summary_history_cap {
        plan["agents"]["a"]["policy"]["max_message_history_bytes"] = json!(cap);
        plan["agents"]["a"]["policy"]["on_history_overflow"] = json!("summarize");
        plan["agents"]["a"]["policy"]["max_total_tokens"] = json!(57);
        responses.push(text("summary", 6, 2));
    }
    responses.push(text("done", 4, 2));
    run(upstream, &plan, responses, dir)
}

fn host_privacy(id: &str, pattern: &str) -> Value {
    json!({"recognizers":[{
        "id":id, "kind":"regex", "action":"redact", "pattern":pattern
    }]})
}

#[cfg(unix)]
fn write_bash_fixture_executable(dir: &Path, name: &str, source: &str) {
    use std::os::unix::fs::PermissionsExt as _;

    let executable = dir.join(name);
    std::fs::write(&executable, source).unwrap();
    std::fs::set_permissions(executable, std::fs::Permissions::from_mode(0o700)).unwrap();
}

#[cfg(unix)]
fn cargo_with_middleware(cwd: &Path, command: &str, model_cap: u32, pii: Option<Value>) -> Run {
    let mut middleware = json!({});
    if matches!(command, "cargo test" | "command cargo test") {
        middleware["command_filter"] = json!({});
    }
    if let Some(pii) = pii {
        middleware["pii"] = pii;
    }
    bash_fixture(cwd, command, model_cap, middleware)
}

#[cfg(unix)]
fn bash_fixture(cwd: &Path, command: &str, model_cap: u32, middleware: Value) -> Run {
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &["Bash"]);
    plan["agents"]["a"]["policy"]["max_tool_output_bytes"] = json!(model_cap);
    if !middleware.as_object().unwrap().is_empty() {
        plan["middleware"] = middleware;
    }
    run_with_options(
        upstream,
        &plan,
        vec![
            tool("cargo-check", "Bash", &json!({"command":command})),
            text("done", 4, 2),
        ],
        cwd,
        RunOptions {
            fixture_path: Some(cwd),
            ..RunOptions::default()
        },
    )
}

#[cfg(unix)]
const MCP_STDERR_SENTINEL: &str = "SHARED_MCP_STDERR_SENTINEL";
#[cfg(unix)]
const MCP_TRACE_FILTER: &str = "orno_core=trace,orno=trace,rmcp=trace";

#[cfg(unix)]
fn excerpted_mcp_run_with_cap(
    mode: &str,
    pipeline_pii: Option<Value>,
    agent_pii: Option<Value>,
    protect_other_agent: bool,
    cap: u32,
) -> (Run, Value) {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = mcp_plan(&upstream.url, dir.path(), mode);
    plan["agents"]["a"]["headers"]["x-fixture-credential"] = json!(FIXTURE_SECRET);
    if let Some(pii) = pipeline_pii {
        plan["middleware"]["pii"] = pii;
    }
    if let Some(pii) = agent_pii {
        plan["agents"]["a"]["middleware"]["pii"] = pii;
    }
    if protect_other_agent {
        plan["agents"]["protected"] = plan["agents"]["a"].clone();
        plan["agents"]["protected"]["middleware"]["pii"] = email_pii();
    }
    let result = run_with_options(
        upstream,
        &plan,
        vec![
            tool(
                "mcp-call",
                "mcp_fake_echo",
                &json!({
                    "message":format!("{} sent-mcp-canary@example.test","x".repeat(70)),
                    "zz_credential":format!("safe {FIXTURE_SECRET} suffix")
                }),
            ),
            text("done", 4, 2),
        ],
        dir.path(),
        RunOptions {
            excerpt_bytes: cap,
            trace_filter: MCP_TRACE_FILTER,
            ..RunOptions::default()
        },
    );
    let received = std::fs::read_to_string(dir.path().join("mcp.jsonl"))
        .expect("configured server received the call");
    let args = serde_json::from_str(received.trim_end()).expect("one MCP call");
    (result, args)
}

#[cfg(unix)]
fn assert_metadata_only_mcp_stderr(result: &Run) {
    let records: Vec<Value> = result
        .stderr
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|record| record["fields"]["message"] == "mcp server stderr")
        .collect();
    // The process emits a startup line and a distinct line during tools/call.
    assert!(records.len() >= 2, "{}", result.stderr);
    for record in records {
        assert_eq!(record["fields"]["mcp.server"], "fake");
        assert!(record["fields"].get("line").is_none(), "{record}");
    }
}

fn field_pii(pointer: &str, action: &str) -> Value {
    json!({"fields":[{"id":"fixture_private_field","pointer":pointer,"action":action}]})
}
