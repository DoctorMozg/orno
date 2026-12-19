//! Opt-in behavior at the production CLI, transport, and tool boundaries.

use std::collections::{BTreeMap, VecDeque};
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::thread;
use std::time::Duration;

use assert_cmd::Command;
use serde_json::{Value, json};

const MODEL: &str = "gpt-5-mini";
const PROVIDER_KEY: &str = "fixture-key";
#[cfg(unix)]
const FIXTURE_SECRET: &str = "ORNO_SYNTHETIC_SECRET_Q7B9K2";
const DEFAULT_TASK: &str = "Synthetic task safe@example.test";
const SHORT_TIMEOUT: Duration = Duration::from_secs(15);
// Leave room for the complete sibling and the Bash headers around a full prefix.
const SPLIT_PIPE_RENDER_CAP: u32 = 264_000;

struct Upstream {
    url: String,
    listener: TcpListener,
    expected_line: Option<&'static str>,
}

struct UpstreamRequest {
    line: String,
    body: String,
    headers: BTreeMap<String, Vec<String>>,
}

impl Upstream {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake upstream");
        listener
            .set_nonblocking(true)
            .expect("allow fixture shutdown");
        Self {
            url: format!("http://{}/v1", listener.local_addr().unwrap()),
            listener,
            expected_line: Some("POST /v1/chat/completions HTTP/1.1"),
        }
    }

    fn capture_all_routes(mut self) -> Self {
        self.expected_line = None;
        self
    }

    fn serve(
        self,
        replies: Vec<Value>,
        stop: &std::sync::mpsc::Receiver<()>,
    ) -> Vec<UpstreamRequest> {
        let mut replies = VecDeque::from(replies);
        let mut requests = Vec::new();
        loop {
            match self.listener.accept() {
                Ok((socket, _)) => {
                    let reply = replies.pop_front();
                    let request = exchange(socket, reply.as_ref());
                    if let Some(expected) = self.expected_line {
                        assert_eq!(request.line, expected);
                    }
                    requests.push(request);
                },
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    if !matches!(
                        stop.recv_timeout(Duration::from_millis(5)),
                        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                    ) {
                        return requests;
                    }
                },
                Err(err) => panic!("fixture accept failed: {err}"),
            }
        }
    }
}

fn exchange(mut socket: TcpStream, reply: Option<&Value>) -> UpstreamRequest {
    socket.set_read_timeout(Some(SHORT_TIMEOUT)).unwrap();
    socket.set_write_timeout(Some(SHORT_TIMEOUT)).unwrap();
    let mut reader = BufReader::new(&mut socket);
    let mut first = String::new();
    reader.read_line(&mut first).unwrap();

    let mut headers = BTreeMap::<String, Vec<String>>::new();
    loop {
        let mut header = String::new();
        assert_ne!(
            reader.read_line(&mut header).unwrap(),
            0,
            "truncated headers"
        );
        if header == "\r\n" {
            break;
        }
        if let Some((name, value)) = header.split_once(':') {
            headers
                .entry(name.to_ascii_lowercase())
                .or_default()
                .push(value.trim().to_owned());
        }
    }
    let length = headers
        .get("content-length")
        .map_or(0, |values| values[0].parse().unwrap());
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();
    let request = String::from_utf8(body).expect("provider request is UTF-8");
    let (status, response) = match reply {
        Some(reply) if reply.get("error").is_some() => ("400 Bad Request", reply.to_string()),
        Some(reply) => ("200 OK", reply.to_string()),
        None => (
            "400 Bad Request",
            r#"{"error":{"message":"unexpected fixture call"}}"#.into(),
        ),
    };
    write!(
        socket,
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
        response.len()
    )
    .unwrap();
    UpstreamRequest {
        line: first.trim_end().to_owned(),
        body: request,
        headers,
    }
}

fn response(message: &Value, finish_reason: &str, input: u64, output: u64) -> Value {
    json!({
        "id": "synthetic-completion",
        "object": "chat.completion",
        "model": MODEL,
        "choices": [{"index": 0, "message": message, "finish_reason": finish_reason}],
        "usage": {
            "prompt_tokens": input,
            "completion_tokens": output,
            "total_tokens": input + output,
            "prompt_tokens_details": {"cached_tokens": 0}
        }
    })
}

fn text(content: &str, input: u64, output: u64) -> Value {
    response(
        &json!({"role":"assistant","content":content}),
        "stop",
        input,
        output,
    )
}

fn tool(id: &str, name: &str, args: &Value) -> Value {
    response(
        &json!({"role":"assistant","content":null,"tool_calls":[tool_call(id, name, args)]}),
        "tool_calls",
        4,
        2,
    )
}

fn tool_call(id: &str, name: &str, args: &Value) -> Value {
    json!({
        "id":id, "type":"function",
        "function":{"name":name,"arguments":args.to_string()}
    })
}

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

#[test]
fn runtime_applies_reserved_completion_and_keeps_any_tighter_spend_cap() {
    // A budget above the spend-derived ceiling leaves no cap before fitting; the reserve sets it.
    for (spend, expected) in [(23, 23), (8192, 41), (100_000, 41)] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &[]);
        plan["agents"]["a"]["policy"]["max_total_tokens"] = json!(spend);
        plan["middleware"]["context_budget"] = context(150, 41);
        let run = run(upstream, &plan, vec![text("ok", 4, 2)], dir.path());
        run.require_success();
        assert_eq!(run.requests.len(), 1);
        assert_provider_cap(&run.requests[0], expected, 150);
    }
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

#[cfg(unix)]
const SUMMARY_REPLY_BYTES: usize = 128;
#[cfg(unix)]
const SUMMARY_HISTORY_BYTES: u64 = 1024;
#[cfg(unix)]
const SUMMARY_REPLY_LEFT: &str = "summary-reply-left-edge-before-truncation";
#[cfg(unix)]
const SUMMARY_REPLY_RIGHT: &str = "@summary-response-canary.example.test";
#[cfg(unix)]
const SUMMARY_MATCH: &str = "TOOL RESULT older-turn:\nINFO summary canary U8SUMMARYTOKEN";
#[cfg(unix)]
const SUMMARY_MATCH_PATTERN: &str = r"TOOL RESULT older-turn:\nINFO summary canary U8SUMMARYTOKEN";

#[cfg(unix)]
fn summary_reply(value: &str) -> String {
    let prefix = "summary body keeps prior decision";
    let pad = SUMMARY_REPLY_BYTES - '…'.len_utf8() - SUMMARY_REPLY_LEFT.len() - prefix.len() - 2;
    format!("{prefix} {} {value} keeps the next step", "x".repeat(pad))
}

#[cfg(unix)]
fn raw_summary_reply() -> String {
    summary_reply(&format!("{SUMMARY_REPLY_LEFT}{SUMMARY_REPLY_RIGHT}"))
}

#[test]
#[cfg(unix)]
fn paid_summary_uses_its_own_cap_and_is_charged_once() {
    assert_paid_summary(
        &paid_summary_run(false, true, DEFAULT_TASK, DEFAULT_PAID_SUMMARY_BUDGET),
        false,
        1500,
        [67, 67, 32, 67],
    );

    let budget = PaidSummaryBudget {
        reserve: 29,
        spend: 50,
        ..DEFAULT_PAID_SUMMARY_BUDGET
    };
    let remaining_after_tool_turns = budget.spend - 2 * (4 + 2);
    let summary_ceiling = SUMMARY_HISTORY_BYTES / 8 / 4;
    assert!(budget.reserve < remaining_after_tool_turns);
    assert!(budget.reserve < summary_ceiling);

    let fitted = paid_summary_run(false, true, DEFAULT_TASK, budget);
    assert_paid_summary(&fitted, false, budget.window, [29, 29, 29, 28]);

    let spend_limited = PaidSummaryBudget {
        spend: 40,
        ..DEFAULT_PAID_SUMMARY_BUDGET
    };
    let remaining_after_tool_turns = spend_limited.spend - 2 * (4 + 2);
    assert!(remaining_after_tool_turns < spend_limited.reserve);
    assert!(remaining_after_tool_turns < summary_ceiling);
    let fitted = paid_summary_run(false, true, DEFAULT_TASK, spend_limited);
    assert_paid_summary(&fitted, false, spend_limited.window, [40, 34, 28, 18]);
}

#[test]
#[cfg(unix)]
fn structured_output_retains_respond_around_a_single_toolless_paid_summary() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &["Bash"]);
    configure_paid_summary(&mut plan);
    plan["agents"]["a"]["policy"]["max_total_tokens"] = json!(57);
    plan["agents"]["a"]["output_schema"] =
        json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"]});
    plan["middleware"]["context_budget"] =
        json!({"window_tokens":1500,"completion_reserve":67,"tools":[]});
    plan["middleware"]["pii"] = email_pii();
    plan["middleware"]["cache_telemetry"] = json!({});
    let args = json!({"command":"printf '%0650d' 0"});
    let marker = dir.path().join("unsolicited-summary-effect");
    let mut summary_reply = response(
        &json!({
            "role":"assistant","content":"summary body keeps prior decision",
            "tool_calls":[tool_call("unsolicited-summary-tool", "Bash", &marker_command(&marker))]
        }),
        "tool_calls",
        7,
        3,
    );
    summary_reply["usage"]["prompt_tokens_details"]["cached_tokens"] = json!(5);
    let result = run(
        upstream,
        &plan,
        vec![
            tool("older-turn", "Bash", &args),
            tool("newer-turn", "Bash", &args),
            summary_reply,
            tool(
                "final-respond",
                "Respond",
                &json!({"answer":"keep this answer"}),
            ),
        ],
        dir.path(),
    );
    result.require_success();
    assert_structured_summary_requests(&result);
    assert_structured_summary_usage(&result);
    assert!(!marker.exists());
    assert!(
        result
            .events("tool_call_recorded")
            .iter()
            .all(|event| event["call_id"] != "unsolicited-summary-tool")
    );
    assert_eq!(
        result.output()["json"],
        json!({"answer":"keep this answer"})
    );
    assert_eq!(
        result.output()["usage"],
        json!({"input_tokens":19,"output_tokens":9,"total_tokens":28,"cost_usd":37})
    );
    result.excludes(&["safe@example.test"]);
}

#[cfg(unix)]
fn assert_structured_summary_requests(result: &Run) {
    assert_eq!(result.requests.len(), 4);
    assert_only_respond_advertised(&result.requests[..2]);
    assert_only_respond_advertised(&result.requests[3..]);
    let summary = summary_prompt_on_wire(result);
    assert!(summary.contains("TOOL CALL older-turn"));
    assert!(summary.contains("TOOL RESULT older-turn:"));
    assert!(summary.contains("Synthetic task [REDACTED:EMAIL]"));
    assert!(summary_reply_on_wire(result).ends_with("summary body keeps prior decision"));
    assert_eq!(
        tool_history_wire_order(&result.requests[3]),
        [("call", "newer-turn"), ("result", "newer-turn")]
    );
    for (request, cap) in result.requests.iter().zip([57, 51, 32, 35]) {
        assert_provider_cap(request, cap, 1500);
    }
}

#[cfg(unix)]
fn assert_structured_summary_usage(result: &Run) {
    assert_eq!(result.events("history_compacted").len(), 1);
    let responses = result.events("llm_response_received");
    assert_eq!(responses.len(), 4);
    assert_eq!(
        responses[2]["content_excerpt"],
        "summary body keeps prior decision"
    );
    assert_eq!(
        responses[2]["usage"],
        json!({"input_tokens":7,"output_tokens":3,"total_tokens":10})
    );
    assert_eq!(responses[2]["cost_usd"], 13.0);
    assert_eq!(
        responses[2]["reported_usage"],
        json!({"input_tokens":7,"output_tokens":3,"cache_read_tokens":5,"cache_write_tokens":null})
    );
}

#[test]
#[cfg(unix)]
fn paid_summary_compresses_evicted_mcp_history() {
    let legacy = paid_summary_run(true, false, DEFAULT_TASK, DEFAULT_PAID_SUMMARY_BUDGET);
    legacy.require_success();
    assert_eq!(legacy.requests.len(), 4);
    assert!(summary_prompt_on_wire(&legacy).contains(
        "TOOL RESULT older-turn:\nINFO summary canary U8SUMMARYTOKEN safely retained neighbor"
    ));
    assert_legacy_summary_reply(&legacy);

    let protected = paid_summary_run(true, true, DEFAULT_TASK, DEFAULT_PAID_SUMMARY_BUDGET);
    assert_paid_summary(&protected, true, 1500, [67, 67, 32, 67]);
    assert_summary_redacts_flattened_mcp_history(&protected);

    let uncompressed = paid_summary_run(
        true,
        true,
        DEFAULT_TASK,
        PaidSummaryBudget {
            mcp_compression: false,
            ..DEFAULT_PAID_SUMMARY_BUDGET
        },
    );
    uncompressed.require_success();
    assert_eq!(uncompressed.requests.len(), 4);
    assert_eq!(
        summary_prompt_on_wire(&uncompressed)
            .matches(MCP_HEARTBEAT)
            .count(),
        18
    );
    let window = protected
        .requests
        .iter()
        .map(|request| model_input_tokens(request) + provider_cap(request))
        .max()
        .unwrap()
        + 8;
    assert!(
        model_input_tokens(&uncompressed.requests[2]) + provider_cap(&uncompressed.requests[2])
            > window
    );
    let tight = paid_summary_run(
        true,
        true,
        DEFAULT_TASK,
        PaidSummaryBudget {
            window,
            ..DEFAULT_PAID_SUMMARY_BUDGET
        },
    );
    assert_paid_summary(&tight, true, window, [67, 67, 32, 67]);
    assert_eq!(tight.requests[..2], protected.requests[..2]);
    assert_eq!(
        summary_prompt_on_wire(&tight),
        summary_prompt_on_wire(&protected)
    );
}

#[cfg(unix)]
fn assert_summary_redacts_flattened_mcp_history(protected: &Run) {
    let summary_prompt = summary_prompt_on_wire(protected);
    assert!(summary_prompt.contains("[REDACTED:REGEX] safely retained neighbor"));
    assert!(!summary_prompt.contains("U8SUMMARYTOKEN"));
    assert!(tool_result(&protected.requests[1], "older-turn").contains("U8SUMMARYTOKEN"));
    let summary_start = protected.events("llm_request_started")[2];
    let excerpt = summary_start["prompt_excerpt"].as_str().unwrap();
    assert!(excerpt.contains("[REDACTED:REGEX] safely retained neighbor"));
    assert!(!excerpt.contains("U8SUMMARYTOKEN"));
    for envelope in &protected.envelopes {
        assert!(!contains_flattened_summary_match(envelope), "{envelope}");
    }
    for line in protected.stderr.lines() {
        let record = serde_json::from_str(line).unwrap_or_else(|_| Value::String(line.to_owned()));
        assert!(!contains_flattened_summary_match(&record), "{line}");
    }
}

#[cfg(unix)]
fn assert_legacy_summary_reply(run: &Run) {
    let raw = raw_summary_reply();
    assert_eq!(
        run.events("llm_response_received")[2]["content_excerpt"],
        raw
    );
    let retained = format!("{}…", &raw[..SUMMARY_REPLY_BYTES - '…'.len_utf8()]);
    assert!(retained.ends_with(&format!("{SUMMARY_REPLY_LEFT}…")));
    let history = summary_reply_on_wire(run);
    assert!(history.ends_with(&retained), "{history}");
    assert!(!history.contains(SUMMARY_REPLY_RIGHT));
}

#[cfg(unix)]
fn contains_flattened_summary_match(value: &Value) -> bool {
    match value {
        Value::String(text) => text.contains(SUMMARY_MATCH) || text.contains(SUMMARY_MATCH_PATTERN),
        Value::Array(items) => items.iter().any(contains_flattened_summary_match),
        Value::Object(fields) => fields.values().any(contains_flattened_summary_match),
        _ => false,
    }
}

#[test]
#[cfg(unix)]
fn paid_summary_redacts_the_task_before_bounding_its_excerpt() {
    const TASK_EXCERPT_BYTES: usize = 8192;
    const WINDOW: u64 = 4000;
    const LEFT: &str = "summary-cutoff-left";
    const RIGHT: &str = "@summary-end.example.test";
    const NEIGHBOR: &str = "summary task safe boundary";
    let pad =
        TASK_EXCERPT_BYTES - '…'.len_utf8() - DEFAULT_TASK.len() - NEIGHBOR.len() - LEFT.len() - 3;
    let task = format!(
        "{DEFAULT_TASK}\n{}\n{NEIGHBOR} {LEFT}{RIGHT}",
        "x".repeat(pad)
    );

    let budget = PaidSummaryBudget {
        window: WINDOW,
        ..DEFAULT_PAID_SUMMARY_BUDGET
    };
    let legacy = paid_summary_run(false, false, &task, budget);
    legacy.require_success();
    assert_eq!(legacy.requests.len(), 4);
    assert!(
        legacy.requests[0]["messages"]
            .to_string()
            .contains(&format!("{LEFT}{RIGHT}"))
    );
    let raw_excerpt = format!("{NEIGHBOR} {LEFT}…\n</task>");
    assert!(summary_prompt_on_wire(&legacy).contains(&raw_excerpt));
    assert!(
        legacy.events("llm_request_started")[2]["prompt_excerpt"]
            .as_str()
            .unwrap()
            .contains(&raw_excerpt)
    );

    let protected = paid_summary_run(false, true, &task, budget);
    assert_paid_summary(&protected, false, WINDOW, [67, 67, 32, 67]);
    let safe_excerpt = format!("{NEIGHBOR} [REDACTED:EMAIL]");
    assert!(summary_prompt_on_wire(&protected).contains(&safe_excerpt));
    assert!(
        protected.events("llm_request_started")[2]["prompt_excerpt"]
            .as_str()
            .unwrap()
            .contains(&safe_excerpt)
    );
    protected.excludes(&[LEFT, RIGHT]);
}

#[cfg(unix)]
#[derive(Clone, Copy)]
struct PaidSummaryBudget {
    window: u64,
    reserve: u64,
    spend: u64,
    mcp_compression: bool,
}

#[cfg(unix)]
const DEFAULT_PAID_SUMMARY_BUDGET: PaidSummaryBudget = PaidSummaryBudget {
    window: 1500,
    reserve: 67,
    spend: 8192,
    mcp_compression: true,
};

#[cfg(unix)]
fn paid_summary_run(
    mcp_history: bool,
    pii_enabled: bool,
    task: &str,
    budget: PaidSummaryBudget,
) -> Run {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let (mut plan, tool_name, args) = if mcp_history {
        (
            mcp_plan(&upstream.url, dir.path(), "summary_repeat"),
            "mcp_fake_echo",
            json!({"message":"inspect synthetic output"}),
        )
    } else {
        (
            spec(&upstream.url, &["Bash"]),
            "Bash",
            json!({"command":"printf '%0650d' 0"}),
        )
    };
    configure_paid_summary(&mut plan);
    plan["agents"]["a"]["policy"]["max_total_tokens"] = json!(budget.spend);
    plan["middleware"]["context_budget"] = context(budget.window, budget.reserve);
    if mcp_history && budget.mcp_compression {
        plan["middleware"]["compression"] = json!({});
    }
    if pii_enabled {
        let mut pii = email_pii();
        if mcp_history {
            pii["recognizers"].as_array_mut().unwrap().push(json!({
                "id":"summary_only","kind":"regex","action":"redact",
                "pattern":SUMMARY_MATCH_PATTERN
            }));
        }
        plan["middleware"]["pii"] = pii;
    }
    run_with_options(
        upstream,
        &plan,
        vec![
            tool("older-turn", tool_name, &args),
            tool("newer-turn", tool_name, &args),
            text(&raw_summary_reply(), 7, 3),
            text("final", 5, 1),
        ],
        dir.path(),
        RunOptions {
            task,
            ..RunOptions::default()
        },
    )
}

#[cfg(unix)]
fn configure_paid_summary(plan: &mut Value) {
    plan["agents"]["a"]["policy"]["max_message_history_bytes"] = json!(SUMMARY_HISTORY_BYTES);
    plan["agents"]["a"]["policy"]["on_history_overflow"] = json!("summarize");
    plan["agents"]["a"]["price"] =
        json!({"input_usd_per_mtok":1_000_000,"output_usd_per_mtok":2_000_000});
}

#[cfg(unix)]
fn assert_paid_summary(run: &Run, compress: bool, window: u64, caps: [u64; 4]) {
    run.require_success();
    assert_eq!(run.requests.len(), 4);
    let summary_prompt = summary_prompt_on_wire(run);
    assert!(summary_prompt.contains("TOOL CALL older-turn"));
    assert!(!summary_prompt.contains("newer-turn"));
    if compress {
        assert_eq!(summary_prompt.matches(MCP_HEARTBEAT).count(), 1);
        assert!(summary_prompt.contains("17 identical lines"));
        assert!(summary_prompt.contains(MCP_NOVEL_LINE));
        assert_eq!(
            run.events("mcp_tool_call_completed")[0]["output_excerpt"]
                .as_str()
                .unwrap()
                .matches(MCP_HEARTBEAT)
                .count(),
            18
        );
    }
    for (request, cap) in run.requests.iter().zip(caps) {
        assert_provider_cap(request, cap, window);
    }
    let safe_reply = summary_reply("[REDACTED:EMAIL]");
    assert!(summary_reply_on_wire(run).ends_with(&safe_reply));
    assert_eq!(
        run.output()["usage"],
        json!({"input_tokens":20,"output_tokens":8,"total_tokens":28,"cost_usd":36})
    );
    assert_summary_lifecycle(run, &safe_reply);
    assert_eq!(run.events("history_compacted").len(), 1);
    run.excludes(&["safe@example.test", SUMMARY_REPLY_LEFT, SUMMARY_REPLY_RIGHT]);
}

#[cfg(unix)]
fn summary_reply_on_wire(run: &Run) -> &str {
    run.requests[3]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "user")
        .filter_map(|message| message["content"].as_str())
        .find(|content| content.contains("summary body keeps prior decision"))
        .expect("the request after compaction includes the summary reply")
}

#[cfg(unix)]
fn summary_prompt_on_wire(run: &Run) -> &str {
    let summary = &run.requests[2];
    assert!(
        summary
            .get("tools")
            .is_none_or(|v| v.as_array().unwrap().is_empty())
    );
    let [system, task] = summary["messages"].as_array().unwrap().as_slice() else {
        panic!("paid summary uses only its own system and user messages");
    };
    assert_eq!(system["role"], "system");
    assert!(
        system["content"]
            .as_str()
            .unwrap()
            .contains("compress the earlier part")
    );
    assert_eq!(task["role"], "user");
    task["content"].as_str().unwrap()
}

#[cfg(unix)]
fn assert_summary_lifecycle(run: &Run, safe_reply: &str) {
    let lifecycle = run.llm_lifecycle();
    assert_eq!(lifecycle.len(), 8);
    let node = run.events("node_started")[0];
    for (index, (pair, (prompt, completion, excerpt))) in lifecycle
        .as_chunks::<2>()
        .0
        .iter()
        .zip([(4, 2, ""), (4, 2, ""), (7, 3, safe_reply), (5, 1, "final")])
        .enumerate()
    {
        let start = pair[0];
        let response = pair[1];
        assert_eq!(start["type"], "llm_request_started");
        assert_eq!(response["type"], "llm_response_received");
        for field in ["run_id", "node_id"] {
            assert_eq!(start[field], node[field]);
            assert_eq!(response[field], node[field]);
        }
        assert_eq!(start["provider"], "openai");
        assert_eq!(start["model"], MODEL);
        assert_eq!(response["usage"]["input_tokens"], prompt);
        assert_eq!(response["usage"]["output_tokens"], completion);
        assert_eq!(response["content_excerpt"], excerpt);
        let prompt_excerpt = start["prompt_excerpt"].as_str().unwrap();
        if index == 2 {
            assert!(prompt_excerpt.contains("The agent's task:"));
        }
        assert!(prompt_excerpt.contains("Synthetic task [REDACTED:EMAIL]"));
    }
}

#[test]
fn tool_selection_preserves_required_respond_and_legacy_dispatch_authority() {
    let mut denied = Vec::new();
    for selected in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["SetState"]);
        plan["agents"]["a"]["policy"]["allow_context_writes"] = json!(true);
        plan["agents"]["a"]["output_schema"] = json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"]});
        if selected {
            plan["middleware"]["context_budget"] =
                json!({"window_tokens":1000,"completion_reserve":31,"tools":[]});
        }
        let result = run(
            upstream,
            &plan,
            vec![
                tool(
                    "state-call",
                    "SetState",
                    &json!({"key":"visible","value":true}),
                ),
                tool("produce-answer", "Respond", &json!({"answer":"done"})),
            ],
            dir.path(),
        );
        result.require_success();
        assert_eq!(result.output()["state"], json!({"visible":true}));
        assert_eq!(result.output()["json"], json!({"answer":"done"}));
        denied.push(unlisted_bash_failure(dir.path(), &mut plan));
        let names: Vec<_> = result.requests[0]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["function"]["name"].as_str().unwrap())
            .collect();
        assert!(names.contains(&"Respond"));
        assert_eq!(names.contains(&"SetState"), !selected);
    }
    assert_eq!(denied[0], denied[1]);
}

fn unlisted_bash_failure(cwd: &Path, plan: &mut Value) -> Value {
    let upstream = Upstream::start();
    plan["agents"]["a"]["base_url"] = json!(upstream.url);
    let marker = cwd.join("unexpected-effect");
    let denied = run(
        upstream,
        plan,
        vec![tool("unlisted-call", "Bash", &marker_command(&marker))],
        cwd,
    );
    assert!(
        !denied.status.success(),
        "unlisted tool terminates the call"
    );
    assert_eq!(denied.requests.len(), 1);
    assert!(!marker.exists());
    for envelope in &denied.envelopes {
        let tool_denial = envelope["event"]["type"] == "tool_denied"
            || envelope["event"]["failure"]["kind"] == "tool_denied";
        let v10 = V10_EVENTS.contains(&envelope["event"]["type"].as_str().unwrap());
        let expected = if tool_denial {
            9
        } else if v10 {
            10
        } else {
            7
        };
        assert_eq!(envelope["schema_version"], expected, "{envelope}");
    }
    assert_eq!(
        denied.events("tool_denied"),
        vec![&json!({
            "type":"tool_denied","run_id":denied.events("run_started")[0]["run_id"],
            "node_id":"a#1","tool_name":"Bash","reason":"tool is not listed in allowed_tools",
            "reason_code":"not_listed","terminal":true
        })]
    );
    let failure = &denied.events("node_finished")[0]["failure"];
    assert_eq!(
        failure,
        &json!({
            "kind":"tool_denied","tool_name":"Bash",
            "reason":"tool is not listed in allowed_tools","reason_code":"not_listed"
        })
    );
    failure.clone()
}

fn marker_command(marker: &Path) -> Value {
    json!({"command":format!(": > '{}'", marker.display())})
}

#[test]
fn nonempty_selection_advertises_only_selected_schema_and_respond() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &["SetState", "WebFetch"]);
    let agent = &mut plan["agents"]["a"];
    agent["policy"]["allow_context_writes"] = json!(true);
    agent["output_schema"] = json!({"type":"object","required":["answer"],
        "properties":{"answer":{"type":"string"}}});
    plan["middleware"]["context_budget"] =
        json!({"window_tokens":1000,"completion_reserve":31,"tools":["WebFetch"]});
    let run = run(
        upstream,
        &plan,
        vec![tool("answer", "Respond", &json!({"answer":"done"}))],
        dir.path(),
    );
    run.require_success();
    assert_eq!(run.requests.len(), 1);
    let names: Vec<_> = run.requests[0]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["function"]["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["WebFetch", "Respond"]);
    assert_eq!(
        run.requests[0]["tools"][1]["function"]["parameters"],
        plan["agents"]["a"]["output_schema"]
    );
    assert_eq!(run.output()["json"], json!({"answer":"done"}));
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

#[test]
fn correction_is_fitted_and_final_respond_is_sanitized_then_revalidated() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let (mut plan, replies) = missing_respond_fixture(&upstream.url);
    plan["middleware"] = json!({"context_budget":context(1000, 47),"pii":email_pii()});
    let result = run(upstream, &plan, replies, dir.path());
    result.require_success();
    assert_eq!(result.requests.len(), 2);
    for request in &result.requests {
        assert_provider_cap(request, 47, 1000);
        assert_eq!(request["tools"][0]["function"]["name"], "Respond");
        assert_eq!(
            request["tools"][0]["function"]["parameters"],
            plan["agents"]["a"]["output_schema"]
        );
    }
    let answer = result.output()["json"]["answer"].as_str().unwrap();
    assert_eq!(answer, "[REDACTED:EMAIL]");
    let [start, response, correction_start, correction_response]: [&Value; 4] =
        result.llm_lifecycle().try_into().unwrap();
    for (start, response) in [(start, response), (correction_start, correction_response)] {
        assert_eq!(start["type"], "llm_request_started");
        assert_eq!(response["type"], "llm_response_received");
        for field in ["run_id", "node_id"] {
            assert_eq!(start[field], response[field]);
        }
        assert_eq!(start["run_id"], result.events("run_started")[0]["run_id"]);
        assert_eq!(start["node_id"], "a#1");
        assert_eq!(start["prompt_excerpt"], "Synthetic task [REDACTED:EMAIL]");
        assert_eq!(start["system_excerpt"], "Synthetic runtime fixture.");
    }
    assert_eq!(
        response["content_excerpt"],
        "text that needs correction [REDACTED:EMAIL]"
    );
    assert_eq!(correction_response["content_excerpt"], "");
    result.excludes(&[
        "safe@example.test",
        "output@example.test",
        "success-text@example.test",
    ]);
}

#[test]
fn privacy_sanitizes_generated_missing_respond_correction() {
    const MATCH: &str = "was not delivered";
    const INSTRUCTION: &str = "Call the `Respond` tool with your final answer.";
    for protect in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let (mut plan, replies) = missing_respond_fixture(&upstream.url);
        if protect {
            plan["middleware"]["pii"] = json!({"recognizers":[{
                "id":"missing_respond_instruction","kind":"regex","action":"redact","pattern":MATCH
            }]});
        }
        let result = run(upstream, &plan, replies, dir.path());
        result.require_success();
        assert_eq!(result.requests.len(), 2);
        assert_eq!(
            result.output()["json"],
            json!({"answer":"output@example.test"})
        );
        assert!(!result.request_bodies[0].contains(MATCH));
        let wire = &result.request_bodies[1];
        assert_eq!(
            wire.contains(MATCH),
            !protect,
            "second HTTP request: {wire}"
        );
        assert!(wire.contains(INSTRUCTION));
        let correction = result.requests[1]["messages"]
            .as_array()
            .unwrap()
            .last()
            .unwrap();
        assert_eq!(correction["role"], "user");
        let replacement = if protect { "[REDACTED:REGEX]" } else { MATCH };
        assert_eq!(
            correction["content"],
            format!("Your answer {replacement}. {INSTRUCTION}")
        );
        if protect {
            result.excludes(&[MATCH]);
        }
    }
}

#[test]
fn privacy_refuses_respond_invalidated_by_redaction() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let (mut plan, _) = missing_respond_fixture(&upstream.url);
    plan["middleware"]["pii"] = email_pii();
    plan["agents"]["a"]["output_schema"]["properties"]["answer"]["format"] = json!("email");
    plan["agents"]["a"]["output_schema"]["properties"]["answer"]["pattern"] = json!("@");
    let invalidated = run(
        upstream,
        &plan,
        vec![tool(
            "only-raw-valid",
            "Respond",
            &json!({"answer":"output@example.test"}),
        )],
        dir.path(),
    );
    assert_eq!(invalidated.requests.len(), 1);
    invalidated.excludes(&["output@example.test"]);
    invalidated.require_privacy_failure();
}

#[test]
fn privacy_sanitizes_synthesized_invalid_respond_feedback() {
    const MATCH: &str = "/answer: true";
    for protect in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &[]);
        plan["agents"]["a"]["output_schema"] = json!({"type":"object","properties":{"answer":{"type":"integer"}},"required":["answer"]});
        if protect {
            plan["middleware"]["context_budget"] = context(1000, 47);
            plan["middleware"]["pii"] = json!({"recognizers":[{
                "id":"correction_only","kind":"regex","action":"redact","pattern":MATCH
            }]});
        }
        let result = run(
            upstream,
            &plan,
            vec![
                tool("invalid-answer", "Respond", &json!({"answer":true})),
                tool("fixed-answer", "Respond", &json!({"answer":42})),
            ],
            dir.path(),
        );
        result.require_success();
        assert_eq!(result.requests.len(), 2);
        assert!(!result.requests[0].to_string().contains(MATCH));
        let feedback = tool_result(&result.requests[1], "invalid-answer");
        let recorded = result.events("tool_call_recorded");
        assert_eq!(recorded[0]["call_id"], "invalid-answer");
        assert_eq!(recorded[0]["output_excerpt"], feedback);
        assert!(feedback.starts_with("error: arguments do not match the output schema:"));
        assert!(feedback.ends_with("Call `Respond` again with corrected arguments."));
        assert_eq!(result.output()["json"], json!({"answer":42}));
        if protect {
            assert!(feedback.contains(r#"[REDACTED:REGEX] is not of type "integer""#));
            for request in &result.requests {
                assert_provider_cap(request, 47, 1000);
            }
            result.excludes(&[MATCH]);
        } else {
            assert!(feedback.contains(r#"/answer: true is not of type "integer""#));
        }
    }
}

#[test]
fn exhausted_respond_keeps_its_typed_failure_with_safe_diagnostics() {
    const RAW: &str = "/answer: true";
    for protect in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let (mut plan, _) = missing_respond_fixture(&upstream.url);
        plan["agents"]["a"]["output_schema"]["properties"]["answer"]["type"] = json!("integer");
        if protect {
            plan["middleware"]["pii"] = json!({"recognizers":[{
                "id":"terminal_validation","kind":"regex","action":"redact","pattern":RAW
            }]});
        }
        let result = run(
            upstream,
            &plan,
            vec![
                text("missing the first Respond", 4, 2),
                text("missing the second Respond", 4, 2),
                tool("terminal-invalid", "Respond", &json!({"answer":true})),
            ],
            dir.path(),
        );
        assert!(!result.status.success());
        assert_eq!(result.requests.len(), 3);
        let node = &result.events("node_finished")[0]["failure"];
        assert_eq!(node["kind"], "output_schema_violation");
        let subject = if protect { "[REDACTED:REGEX]" } else { RAW };
        let expected = format!(r#"{subject} is not of type "integer""#);
        assert_eq!(node["errors"], json!([expected]));
        let propagated = &result.events("run_finished")[0]["error"];
        assert_eq!(propagated["kind"], "exception");
        assert!(propagated["message"].as_str().unwrap().contains(&expected));
        assert!(result.stderr.contains("run failed:"));
        assert!(result.stderr.contains(subject));
        if protect {
            result.excludes(&[RAW]);
        }
    }
}

#[test]
#[cfg(unix)]
fn correction_selects_respond_and_compresses_paired_tool_history() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = mcp_plan(&upstream.url, dir.path(), "repeat");
    plan["middleware"] = json!({
        "context_budget":{"window_tokens":1000,"completion_reserve":47,"tools":[]},
        "compression":{},"pii":email_pii()
    });
    plan["agents"]["a"]["output_schema"] =
        json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"]});
    plan["agents"]["a"]["policy"]["max_parse_retries"] = json!(1);
    let result = run(
        upstream,
        &plan,
        vec![
            tool(
                "omitted-call",
                "mcp_fake_echo",
                &json!({"message":"collect evidence"}),
            ),
            text("ordinary answer correction-canary@example.test", 4, 2),
            tool(
                "respond-corrected",
                "Respond",
                &json!({"answer":"accepted"}),
            ),
        ],
        dir.path(),
    );
    result.require_success();
    assert_eq!(result.requests.len(), 3);
    let completed = result.events("mcp_tool_call_completed");
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0]["call_id"], "omitted-call");
    assert_eq!(completed[0]["ok"], true);
    assert_only_respond_advertised(&result.requests);
    let correction = &result.requests[2];
    assert_provider_cap(correction, 47, 1000);
    assert!(
        correction["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| {
                message["role"] == "user"
                    && message["content"]
                        .as_str()
                        .unwrap()
                        .contains("Call the `Respond` tool")
            })
    );
    assert_eq!(
        tool_history_wire_order(correction),
        [("call", "omitted-call"), ("result", "omitted-call")]
    );
    let history = tool_result(correction, "omitted-call");
    assert_eq!(history.matches(MCP_HEARTBEAT).count(), 1);
    assert!(history.contains("89 identical lines"));
    assert!(history.contains(MCP_NOVEL_LINE));
    assert_eq!(result.output()["json"], json!({"answer":"accepted"}));
    result.excludes(&["correction-canary@example.test"]);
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

#[test]
fn protected_input_overflow_is_typed_and_skips_provider() {
    const WINDOW: u64 = 120;
    const RESERVE: u64 = 10;
    const CANARY: &str = "Q7U8";
    let run_case = |window, system: &str, privacy_enabled| {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &[]);
        plan["middleware"]["context_budget"] = context(window, RESERVE);
        plan["agents"]["a"]["system"] = json!(system);
        if privacy_enabled {
            plan["middleware"]["pii"] = json!({"recognizers":[{
                "id":"short_canary","kind":"regex","pattern":CANARY,"action":"redact"
            }]});
        }
        run(upstream, &plan, vec![text("done", 4, 2)], dir.path())
    };

    let sensitive_system = format!("{CANARY} ").repeat(40);
    let raw = run_case(WINDOW, &sensitive_system, false);
    raw.require_success();
    let [raw_request] = raw.requests.as_slice() else {
        panic!("the original input must reach the provider once");
    };
    assert!(model_input_tokens(raw_request) + RESERVE <= WINDOW);

    let oversized_system = "protected input ".repeat(100);
    for (case, window, system, privacy_enabled) in [
        ("expanded by privacy", WINDOW, &sensitive_system, true),
        ("already oversized", 80, &oversized_system, false),
    ] {
        let result = run_case(window, system, privacy_enabled);
        assert_initial_context_overflow(&result, case, CANARY);
    }

    let wide = run_case(2 * WINDOW, &sensitive_system, true);
    wide.require_success();
    let [expanded_request] = wide.requests.as_slice() else {
        panic!("the wider window must send the expanded input once");
    };
    let mut expected_messages = raw_request["messages"].clone();
    let system_message = expected_messages
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|message| message["role"] == "system")
        .expect("system prompt reaches the provider");
    assert_eq!(system_message["content"], sensitive_system);
    system_message["content"] = json!(sensitive_system.replace(CANARY, "[REDACTED:REGEX]"));
    assert_eq!(expanded_request["messages"], expected_messages);
    assert!(model_input_tokens(expanded_request) > WINDOW);
    wide.excludes(&[CANARY]);
}

fn assert_initial_context_overflow(result: &Run, case: &str, canary: &str) {
    assert!(result.requests.is_empty(), "{case}: reached the provider");
    assert!(
        result.llm_lifecycle().is_empty(),
        "{case}: local refusal started an LLM lifecycle"
    );
    assert!(!result.status.success(), "{case}");
    assert_eq!(
        result.events("node_finished")[0]["failure"]["kind"],
        "context_overflow",
        "{case}"
    );
    assert!(result.envelopes.iter().any(|envelope| {
        envelope["event"]["type"] == "node_finished" && envelope["schema_version"] == 8
    }));
    result.excludes(&[canary]);
}

#[test]
fn privacy_shrinkage_makes_previously_oversized_input_sendable() {
    const RESERVE: u64 = 23;
    const EMAIL: &str = "provider-budget-canary@long-synthetic-domain-for-testing.example.test";
    let system = format!("{EMAIL} ").repeat(16);
    let run_case = |window, protect| {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &[]);
        plan["agents"]["a"]["system"] = json!(system);
        plan["middleware"]["context_budget"] = context(window, RESERVE);
        if protect {
            plan["middleware"]["pii"] = email_pii();
        }
        run(upstream, &plan, vec![text("done", 4, 2)], dir.path())
    };
    let raw = run_case(2000, false);
    raw.require_success();
    assert_eq!(raw.requests.len(), 1);
    let mut redacted = raw.requests[0].clone();
    redacted["messages"][0]["content"] = json!(system.replace(EMAIL, "[REDACTED:EMAIL]"));
    redacted["messages"][1]["content"] =
        json!(DEFAULT_TASK.replace("safe@example.test", "[REDACTED:EMAIL]"));
    let window = model_input_tokens(&redacted) + RESERVE + 1;
    assert!(model_input_tokens(&raw.requests[0]) + RESERVE > window);

    let protected = run_case(window, true);
    protected.require_success();
    assert_eq!(protected.requests.len(), 1);
    assert_eq!(protected.requests[0]["messages"], redacted["messages"]);
    assert_provider_cap(&protected.requests[0], RESERVE, window);
    protected.excludes(&[EMAIL]);

    let disabled = run_case(window, false);
    assert!(!disabled.status.success());
    assert!(disabled.requests.is_empty());
    assert_eq!(
        disabled.events("node_finished")[0]["failure"]["kind"],
        "context_overflow"
    );
}

#[test]
fn protected_correction_overflow_refuses_before_the_second_send() {
    const RESERVE: u64 = 47;
    const RAW: &str = "Your answer was not delivered.";
    let run_case = |window, protect| run_correction_budget_fixture(window, RESERVE, protect);
    let raw = run_case(1500, false);
    raw.require_success();
    assert_eq!(raw.requests.len(), 2);
    assert!(raw.request_bodies[1].contains(RAW));

    let raw_minimum = minimum_correction_request(&raw.requests[1]);
    let mut expanded_minimum = raw_minimum.clone();
    let correction = expanded_minimum["messages"]
        .as_array_mut()
        .unwrap()
        .last_mut()
        .unwrap();
    assert_eq!(correction["role"], "user");
    correction["content"] = json!(
        correction["content"]
            .as_str()
            .unwrap()
            .replace(RAW, "Your answer [REDACTED:REGEX] not [REDACTED:REGEX].",)
    );
    let window = model_input_tokens(&raw_minimum) + RESERVE + 1;
    assert!(model_input_tokens(&raw.requests[0]) + RESERVE <= window);
    assert!(model_input_tokens(&raw.requests[1]) + RESERVE > window);
    assert!(model_input_tokens(&expanded_minimum) + RESERVE > window);

    let fitting = run_case(window, false);
    let refused = run_case(window, true);
    assert!(!refused.status.success());
    assert_eq!(refused.requests, raw.requests[..1]);
    assert_provider_cap(&refused.requests[0], RESERVE, window);
    let lifecycle = refused.llm_lifecycle();
    assert_eq!(lifecycle.len(), 2);
    assert_eq!(lifecycle[0]["type"], "llm_request_started");
    assert_eq!(lifecycle[1]["type"], "llm_response_received");
    assert!(refused.envelopes.iter().any(|envelope| {
        envelope["event"]["type"] == "node_finished"
            && envelope["event"]["failure"]["kind"] == "context_overflow"
            && envelope["schema_version"] == 8
    }));
    refused.excludes(&[RAW]);

    fitting.require_success();
    assert_eq!(fitting.requests.len(), 2);
    assert_eq!(fitting.requests[1], raw_minimum);
    assert_provider_cap(&fitting.requests[1], RESERVE, window);

    let expanded = run_case(1500, true);
    expanded.require_success();
    assert_eq!(expanded.requests.len(), 2);
    assert_eq!(expanded.requests[0], raw.requests[0]);
    assert_eq!(
        minimum_correction_request(&expanded.requests[1]),
        expanded_minimum
    );
    expanded.excludes(&[RAW]);
}

fn run_correction_budget_fixture(window: u64, reserve: u64, protect: bool) -> Run {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let (mut plan, replies) = missing_respond_fixture(&upstream.url);
    plan["middleware"]["context_budget"] = context(window, reserve);
    if protect {
        plan["middleware"]["pii"] = json!({"recognizers":[{
            "id":"correction_words","kind":"regex","action":"redact",
            "pattern":r"\b(?:was|delivered)\b"
        }]});
    }
    run(upstream, &plan, replies, dir.path())
}

fn minimum_correction_request(request: &Value) -> Value {
    // The older assistant turn can be evicted. The initial instructions,
    // Respond schema and newest User correction must still fit together.
    let mut projected = request.clone();
    projected["messages"]
        .as_array_mut()
        .unwrap()
        .retain(|message| message["role"] != "assistant");
    projected
}

#[test]
fn opt_in_cache_usage_is_separate_from_charge_and_disabled_wire_shape() {
    let dir = tempfile::tempdir().unwrap();
    for (read, write) in [(Some(2), Some(1)), (Some(0), Some(0)), (None, None)] {
        let mut provider_reply = text("done complete@fixture.test", 4, 2);
        let usage = provider_reply["usage"].as_object_mut().unwrap();
        if let (Some(read), Some(write)) = (read, write) {
            usage.insert(
                "prompt_tokens_details".into(),
                json!({"cached_tokens":read,"cache_creation_tokens":write}),
            );
        } else {
            usage.remove("prompt_tokens_details");
        }
        let expected = expected_usage(read, write);
        let mut observed = Vec::new();
        for enabled in [None, Some(false), Some(true)] {
            let result = run_cache_telemetry(dir.path(), enabled, provider_reply.clone());
            result.require_success();
            assert_eq!(result.requests.len(), 1);
            assert_eq!(result.events("llm_request_started").len(), 1);
            let events = result.events("llm_response_received");
            assert_eq!(events.len(), 1);
            let response = events[0];
            assert_eq!(response["usage"], expected);
            assert_eq!(response["cost_usd"], 8.0);
            // Without pii, the AgentResult carries the same nonzero cache counts as the event.
            let mut agent_usage = expected.clone();
            agent_usage["cost_usd"] = json!(8);
            assert_eq!(result.output()["usage"], agent_usage);
            if enabled == Some(true) {
                assert_eq!(
                    response["reported_usage"],
                    json!({
                        "input_tokens":4,"output_tokens":2,
                        "cache_read_tokens":read,"cache_write_tokens":write
                    })
                );
            } else {
                assert_legacy_llm_wire_shape(&result, &expected);
            }
            let wire_events: Vec<_> = result
                .envelopes
                .iter()
                .map(|envelope| {
                    let mut event = envelope["event"].clone();
                    event.as_object_mut().unwrap().remove("run_id");
                    (envelope["schema_version"].clone(), event)
                })
                .collect();
            observed.push((result.requests[0].clone(), wire_events));
        }
        assert_eq!(
            observed[0], observed[1],
            "explicit disable preserves legacy wire shape"
        );
        assert_eq!(
            observed[0].0, observed[2].0,
            "telemetry leaves provider request intact"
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

/// Cache counts reach `usage` whatever `cache_telemetry` says; a None or zero count is omitted.
fn expected_usage(read: Option<u32>, write: Option<u32>) -> Value {
    let mut usage = json!({"input_tokens":4,"output_tokens":2,"total_tokens":6});
    for (field, count) in [("cache_read_tokens", read), ("cache_write_tokens", write)] {
        if let Some(count) = count.filter(|&count| count > 0) {
            usage[field] = json!(count);
        }
    }
    usage
}

fn run_cache_telemetry(cwd: &Path, enabled: Option<bool>, provider_reply: Value) -> Run {
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &[]);
    plan["agents"]["a"]["price"] =
        json!({"input_usd_per_mtok":1_000_000,"output_usd_per_mtok":2_000_000});
    if let Some(enabled) = enabled {
        plan["middleware"]["cache_telemetry"] = json!({});
        if !enabled {
            plan["agents"]["a"]["middleware"]["cache_telemetry"] = json!(false);
        }
    }
    run(upstream, &plan, vec![provider_reply], cwd)
}

fn assert_legacy_llm_wire_shape(run: &Run, usage: &Value) {
    assert_eq!(provider_cap(&run.requests[0]), 8192);
    assert!(run.requests[0].get("max_tokens").is_none());
    for envelope in &run.envelopes {
        let v10 = V10_EVENTS.contains(&envelope["event"]["type"].as_str().unwrap());
        assert_eq!(
            envelope["schema_version"],
            if v10 { 10 } else { 7 },
            "{envelope}"
        );
    }
    let events = run.llm_lifecycle();
    let [start, response] = events.as_slice() else {
        panic!("a legacy one-request run emits a start and a response");
    };
    let run_id = run.events("run_started")[0]["run_id"].as_str().unwrap();
    assert!(!run_id.is_empty());
    assert_eq!(
        **start,
        json!({
            "type":"llm_request_started","run_id":run_id,"node_id":"a#1",
            "provider":"openai","model":MODEL,
            "prompt_excerpt":"Synthetic task safe@example.test",
            "system_excerpt":"Synthetic runtime fixture."
        })
    );
    assert_eq!(
        **response,
        json!({
            "type":"llm_response_received","run_id":run_id,"node_id":"a#1",
            "finish_reason":"stop","usage":usage,
            "cost_usd":8.0,"content_excerpt":"done complete@fixture.test"
        })
    );
}

#[cfg(unix)]
const MCP_HEARTBEAT: &str = "INFO periodic fixture heartbeat completed";
#[cfg(unix)]
const MCP_NOVEL_LINE: &str = "ERROR preserved synthetic failure";
#[cfg(unix)]
const MCP_FIXTURE: &str = r#"
import json
from pathlib import Path
import sys

path, mode = Path(sys.argv[1]), sys.argv[2]
if mode == "stderr_invalid":
    sys.stderr.buffer.write(b"bad \xff line\n" + b"x" * (1024 * 1024) +
                            b"OVERSIZED_STDERR_TAIL\nSTDERR_AFTER_INVALID\n")
    sys.stderr.buffer.flush()
print("server-stderr-canary@example.test", file=sys.stderr, flush=True)
for line in sys.stdin:
    msg = json.loads(line)
    method = msg.get("method")
    if method == "initialize":
        result = {"protocolVersion":"2024-11-05","capabilities":{"tools":{}},
                  "serverInfo":{"name":"fixture","version":"1"}}
    elif method == "tools/list":
        if mode == "discovery_error":
            err = {"code":-32603,"message":"DISCOVERY_DIAGNOSTIC_SENTINEL"}
            print(json.dumps({"jsonrpc":"2.0","id":msg["id"],"error":err}), flush=True)
            continue
        schema = {"type":"object","properties":{"message":{"type":"string"}},"required":["message"]}
        if mode == "pattern":
            schema["properties"]["message"]["pattern"] = "@"
        if mode == "numeric_field":
            schema["properties"]["details"] = {"type":"object","properties":{
                "private_id":{"type":["integer","string"]}},"required":["private_id"]}
            schema["required"].append("details")
        if mode == "sensitive_schema":
            schema["properties"]["message"]["description"] = "Schema fixture " * 12 + "schema-owner@example.test"
        if mode == "nested_target":
            endpoint = {"type":"object","properties":{"endpoint":{"type":"string"}},"required":["endpoint"]}
            route = {"type":"object","properties":{"targets":{"type":"array","items":endpoint}},"required":["targets"]}
            schema["properties"]["route"] = route
            schema["required"].append("route")
        result = {"tools":[{"name":"echo","description":"Synthetic fixture","inputSchema":schema}]}
    elif method == "tools/call":
        assert msg["params"]["name"] == "echo"
        with path.open("a") as received:
            received.write(json.dumps(msg["params"]["arguments"]) + "\n")
        print("SHARED_MCP_STDERR_SENTINEL", file=sys.stderr, flush=True)
        if mode == "success":
            print("malformed-decoder-canary@example.test", flush=True)
        if mode in ("protocol_error", "protocol_error_fields"):
            err = {"code":-32603,"message":"safe context for rpc-reject-canary@example.test before retry"}
            if mode == "protocol_error_fields":
                err["data"] = {"private_id":"RPC_SYNTHETIC_ID","label":"safe RPC sibling"}
            print(json.dumps({"jsonrpc":"2.0","id":msg["id"],"error":err}), flush=True)
            continue
        if mode in ("repeat", "summary_repeat"):
            repeated = 18 if mode == "summary_repeat" else 90
            contents = "INFO periodic fixture heartbeat completed\n" * repeated + "ERROR preserved synthetic failure"
            if mode == "summary_repeat":
                contents = "INFO summary canary U8SUMMARYTOKEN safely retained neighbor\n" + contents
        elif mode == "env_error":
            import os
            contents = ("credentials rejected: " + os.environ["GITHUB_TOKEN"] +
                        " and " + os.environ["UPSTREAM_ID"])
        elif mode == "tool_error":
            contents = "x"*83 + " rejected-mcp-canary@example.test"
        else:
            contents = "x"*83 + " returned-mcp-canary@example.test"
        result = {"content":[{"type":"text","text":contents}],"isError":mode in ("tool_error", "env_error")}
        if mode.startswith("field_"):
            structured = {"private_id":"MCP_SYNTHETIC_STRUCTURED_ID","label":"structured neighbor"}
            text_json = {"private_id":"MCP_SYNTHETIC_TEXT_ID","label":"text neighbor"}
            blocks = []
            if mode not in ("field_structured_only", "field_structured_error", "field_split", "field_split_error"):
                blocks.append("plain neighbor")
            if mode in ("field_copies", "field_exact_copy"):
                blocks.append(json.dumps(structured))
            if mode == "field_copies":
                text_copy = {"private_id":"MCP_SYNTHETIC_COPY_ID","label":"distinct text copy neighbor"}
                blocks.append(json.dumps(text_copy))
            if mode == "field_block_later_text":
                blocks.append(json.dumps({"label":"safe earlier JSON neighbor"}))
            if mode in ("field_copies", "field_exact_copy", "field_json_error", "field_block_later_text"):
                blocks.append(json.dumps(text_json))
            if mode in ("field_split", "field_split_error", "field_mixed_split"):
                blocks.extend(json.dumps(text_json, indent=2).splitlines())
            if mode in ("field_multiline", "field_multiline_error"):
                blocks = ["fixture prose start\nfixture prose end\nsafe neighboring line",
                          json.dumps(text_json, indent=2)]
            if mode in ("field_compact_success", "field_compact_error", "field_compact_structured"):
                blocks = [] if mode == "field_compact_structured" else [
                    json.dumps(text_json, indent=2).replace('"label":', '"label" :')
                ]
            if mode == "field_compact_structured":
                structured["label"] = "structured neighbor\nMCP_SYNTHETIC_RENDER_MARKER"
            if mode in ("field_embedded", "field_embedded_error", "field_embedded_duplicate"):
                document = json.dumps(text_json)
                if mode == "field_embedded_duplicate":
                    blocks = ["fixture prose start\nfixture prose end",
                              "safe intro\n" + document + "\nsafe outro", document]
                else:
                    blocks = ["safe intro\n" + document + "\nsafe outro"]
            if mode == "field_inline":
                blocks = ["fixture prose start\nfixture prose end\nsafe intro " +
                          json.dumps(text_json) + " safe outro"]
            if mode == "field_repeat_key":
                blocks = ['{"parent":{"private_id":"MCP_SYNTHETIC_REPEATED_KEY_ID"},'
                          '"par\\u0065nt":{"label":"safe replacement"}}']
            if mode == "field_scalar_error":
                blocks = ['"fixture scalar payload for exact cap"']
            if mode == "field_numeric_scalar":
                blocks = ["123"]
            if mode == "field_decimal_scalar":
                blocks = ["9007199254740993.0"]
            if mode == "field_prefixed_numeric_error":
                blocks = ["error: 123"]
            if mode in ("field_large_number", "field_large_number_error", "field_number_control"):
                number = "1" if mode == "field_number_control" else "1e400"
                blocks = ['safe intro {"private_id":"MCP_SYNTHETIC_LARGE_NUMBER_ID",'
                          '"value":' + number + '} safe outro']
            result = {"content":[{"type":"text","text":block} for block in blocks],
                      "isError":mode.endswith("_error")}
            if mode not in ("field_json_error", "field_split", "field_split_error", "field_compact_success", "field_compact_error", "field_multiline", "field_multiline_error", "field_embedded", "field_embedded_error", "field_embedded_duplicate", "field_inline", "field_repeat_key", "field_scalar_error", "field_numeric_scalar", "field_decimal_scalar", "field_prefixed_numeric_error", "field_large_number", "field_large_number_error", "field_number_control"):
                result["structuredContent"] = (
                    {"label":"clean structured neighbor"} if mode == "field_block_later_text"
                    else structured
                )
            if mode == "field_copies":
                result["structuredContent"] = {"private_id":"MCP_SYNTHETIC_DISTINCT_STRUCTURED_ID",
                                               "label":"distinct structured neighbor"}
        if mode in ("layout_ambiguous", "layout_precision", "layout_equal", "layout_redacted", "layout_true_copy", "layout_compact"):
            blocks, structured = {
                "layout_ambiguous": (['{"x":1,"x":2}', '{"a":1}'], {"a":1}),
                "layout_precision": (['{"amount":1.00000000000000001}'], {"amount":1.0}),
                "layout_equal": (['{"amount":1.00}'], {"amount":1.0}),
                "layout_redacted": (['{"id":"A"}'], {"id":"B"}),
                "layout_true_copy": (['{"id":"A"}'], {"id":"A"}),
                "layout_compact": (['{\n'
                                    '  "amount": 1.00000000000000001,\n'
                                    '  "nested" : { "keep" : [ 1, 2 ] },\n'
                                    r'  "label": "\u000aMCP_SYNTHETIC_RENDER_MARKER"' '\n}',
                                    '{\n  "other" : 42\n}'], None),
            }[mode]
            result = {"content":[{"type":"text","text":block} for block in blocks]}
            if structured is not None:
                result["structuredContent"] = structured
        if mode in ("layout_distinct", "layout_copy"):
            result = {"content":[{"type":"text","text":"  preserved prose  "},
                                 {"type":"text","text":' { "b": 2, "a": 1 }  '}],
                      "structuredContent":{"a":1,"b":2} if mode == "layout_copy" else {"a":3}}
    else:
        continue
    print(json.dumps({"jsonrpc":"2.0","id":msg["id"],"result":result}), flush=True)
"#;

#[cfg(unix)]
fn mcp_plan(url: &str, dir: &Path, mode: &str) -> Value {
    let script = dir.join("server.py");
    std::fs::write(&script, MCP_FIXTURE).unwrap();
    let mut plan = spec(url, &["mcp.fake.echo"]);
    plan["mcp_servers"] = json!({
        "fake":{"transport":"stdio","command":["python3",script,dir.join("mcp.jsonl"),mode]}
    });
    plan
}

#[test]
#[cfg(unix)]
fn mcp_stderr_drains_invalid_and_oversized_lines() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = mcp_plan(&upstream.url, dir.path(), "stderr_invalid");
    plan["mcp_servers"]["fake"]["startup_timeout_secs"] = json!(3);
    let result = run(
        upstream,
        &plan,
        vec![
            tool("stderr", "mcp_fake_echo", &json!({"message":"hi"})),
            text("done", 4, 2),
        ],
        dir.path(),
    );
    result.require_success();
    assert!(result.stderr.contains("bad � line"));
    assert!(result.stderr.contains("STDERR_AFTER_INVALID"));
    assert!(!result.stderr.contains("OVERSIZED_STDERR_TAIL"));
    assert!(result.stderr.lines().all(|line| line.len() < 16 * 1024));
    assert_eq!(result.events("mcp_server_exited").len(), 1);
}

#[test]
#[cfg(unix)]
fn mcp_structured_result_keeps_layout_with_and_without_privacy() {
    for (mode, expected) in [
        (
            "layout_copy",
            "  preserved prose  \n { \"b\": 2, \"a\": 1 }  ",
        ),
        (
            "layout_distinct",
            "  preserved prose  \n { \"b\": 2, \"a\": 1 }  \n{\"a\":3}",
        ),
    ] {
        for private in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let upstream = Upstream::start();
            let mut plan = mcp_plan(&upstream.url, dir.path(), mode);
            if private {
                plan["middleware"] = json!({"pii":{"recognizers":[
                    {"id":"email","kind":"email","action":"redact"}
                ]}});
            }
            let result = run(
                upstream,
                &plan,
                vec![
                    tool("layout", "mcp_fake_echo", &json!({"message":"hi"})),
                    text("done", 4, 2),
                ],
                dir.path(),
            );
            result.require_success();
            assert_eq!(
                result.events("mcp_tool_call_completed")[0]["output_excerpt"],
                expected,
                "{mode}, privacy = {private}"
            );
        }
    }
}

#[test]
#[cfg(unix)]
fn mcp_reply_regression_ambiguous() {
    assert_mcp_reply_layout(
        "layout_ambiguous",
        false,
        Some("{\"x\":1,\"x\":2}\n{\"a\":1}"),
    );
}

#[test]
#[cfg(unix)]
fn mcp_reply_regression_ambiguous_private() {
    assert_mcp_reply_layout("layout_ambiguous", true, None);
}

#[test]
#[cfg(unix)]
fn mcp_reply_regression_precise_plain() {
    assert_mcp_reply_layout(
        "layout_precision",
        false,
        Some("{\"amount\":1.00000000000000001}\n{\"amount\":1.0}"),
    );
}

#[test]
#[cfg(unix)]
fn mcp_reply_regression_precise_private() {
    assert_mcp_reply_layout(
        "layout_precision",
        true,
        Some("{\"amount\":1.00000000000000001}\n{\"amount\":1.0}"),
    );
}

#[test]
#[cfg(unix)]
fn mcp_reply_regression_equal_plain() {
    assert_mcp_reply_layout("layout_equal", false, Some(r#"{"amount":1.00}"#));
}

#[test]
#[cfg(unix)]
fn mcp_reply_regression_equal_private() {
    assert_mcp_reply_layout("layout_equal", true, Some(r#"{"amount":1.00}"#));
}

#[test]
#[cfg(unix)]
fn mcp_reply_regression_redacted() {
    assert_mcp_reply_layout(
        "layout_redacted",
        true,
        Some("{\"id\":\"[REDACTED:FIELD]\"}\n{\"id\":\"[REDACTED:FIELD]\"}"),
    );
}

#[test]
#[cfg(unix)]
fn mcp_reply_regression_true_copy() {
    assert_mcp_reply_layout(
        "layout_true_copy",
        true,
        Some(r#"{"id":"[REDACTED:FIELD]"}"#),
    );
}

#[test]
#[cfg(unix)]
fn mcp_reply_regression_compact() {
    assert_mcp_reply_layout(
        "layout_compact",
        true,
        Some(
            "{\n  \"amount\": 1.00000000000000001,\n  \"nested\" : { \"keep\" : [ 1, 2 ] },\n  \"label\": \"[REDACTED:REGEX]\"\n}\n{\n  \"other\" : 42\n}",
        ),
    );
}

#[cfg(unix)]
fn assert_mcp_reply_layout(mode: &str, private: bool, expected: Option<&str>) {
    let pii = private.then(|| {
        json!({
            "fields":[{"id":"fixture_id","pointer":"/id","action":"redact"}],
            "recognizers":[{
                "id":"fixture_escape","kind":"regex","action":"redact",
                "pattern":r"\\nMCP_SYNTHETIC_RENDER_MARKER"
            }]
        })
    });
    let (result, _) = excerpted_mcp_run_with_cap(mode, None, pii, false, 512);
    if let Some(expected) = expected {
        result.require_success();
        assert_eq!(tool_result(&result.requests[1], "mcp-call"), expected);
    } else {
        result.require_privacy_failure();
        assert_eq!(result.requests.len(), 1);
    }
}

#[test]
#[cfg(unix)]
fn mcp_error_echoing_literal_env_credentials_is_masked() {
    const TOKEN: &str = "ghp_literalFixtureToken42";
    const OPAQUE: &str = "k9Fq2LzP0wXa7RtY";
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = mcp_plan(&upstream.url, dir.path(), "env_error");
    plan["mcp_servers"]["fake"]["env"] = json!({"GITHUB_TOKEN": TOKEN, "UPSTREAM_ID": OPAQUE});
    let result = run(
        upstream,
        &plan,
        vec![
            tool("env-call", "mcp_fake_echo", &json!({"message":"hi"})),
            text("done", 4, 2),
        ],
        dir.path(),
    );
    result.require_success();
    let output = result.events("mcp_tool_call_completed")[0]["output_excerpt"]
        .as_str()
        .unwrap();
    assert_eq!(output, "credentials rejected: *** and ***");
    assert!(!result.stdout.contains(TOKEN) && !result.stdout.contains(OPAQUE));
}

#[test]
#[cfg(unix)]
fn compression_reduces_only_provider_copy_and_keeps_tool_pairing() {
    let disabled = run_mcp_compression_fixture(false);
    disabled.require_success();
    assert_eq!(disabled.requests.len(), 3);
    let heartbeats = format!("{MCP_HEARTBEAT}\n").repeat(90);
    let original_output = format!("{heartbeats}{MCP_NOVEL_LINE}");
    for (index, id) in [(1, "turn-one"), (2, "turn-one"), (2, "turn-two")] {
        assert_eq!(tool_result(&disabled.requests[index], id), original_output);
    }

    let result = run_mcp_compression_fixture(true);
    result.require_success();
    assert_eq!(
        tool_history_wire_order(&result.requests[2]),
        [
            ("call", "turn-one"),
            ("result", "turn-one"),
            ("call", "turn-two"),
            ("result", "turn-two"),
        ],
    );
    let first_shortened = tool_result(&result.requests[1], "turn-one");
    assert_eq!(
        first_shortened,
        tool_result(&result.requests[2], "turn-one")
    );
    for shortened in [
        first_shortened,
        tool_result(&result.requests[2], "turn-two"),
    ] {
        assert_eq!(shortened.matches(MCP_HEARTBEAT).count(), 1);
        assert!(shortened.contains("89 identical lines"));
        assert!(shortened.contains(MCP_NOVEL_LINE));
    }
    assert_mcp_events_keep_original_output(&result, &original_output);
    assert!(
        result.requests[2]["messages"]
            .to_string()
            .contains("Synthetic runtime fixture.")
    );
    assert_eq!(
        tool_history_wire_order(&disabled.requests[2]),
        tool_history_wire_order(&result.requests[2])
    );
    for (index, id) in [(1, "turn-one"), (2, "turn-one"), (2, "turn-two")] {
        assert_ne!(tool_result(&result.requests[index], id), original_output);
    }
}

#[cfg(unix)]
fn run_mcp_compression_fixture(compress: bool) -> Run {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = mcp_plan(&upstream.url, dir.path(), "repeat");
    if compress {
        plan["middleware"]["compression"] = json!({});
    }
    run(
        upstream,
        &plan,
        vec![
            tool("turn-one", "mcp_fake_echo", &json!({"message":"first"})),
            tool("turn-two", "mcp_fake_echo", &json!({"message":"second"})),
            text("done", 4, 2),
        ],
        dir.path(),
    )
}

#[cfg(unix)]
fn assert_mcp_events_keep_original_output(result: &Run, original_output: &str) {
    let completed = result.events("mcp_tool_call_completed");
    assert_eq!(completed.len(), 2);
    assert_eq!(completed[1]["call_id"], "turn-two");
    assert_eq!(completed[1]["ok"], true);
    assert_eq!(
        completed[1]["output_excerpt"]
            .as_str()
            .unwrap()
            .matches("INFO periodic fixture heartbeat completed")
            .count(),
        90,
    );
    let recorded = result.events("tool_call_recorded");
    assert_eq!(recorded.len(), 2);
    for (event, call_id) in recorded.iter().zip(["turn-one", "turn-two"]) {
        assert_eq!(event["call_id"], call_id);
        assert_eq!(event["output_excerpt"].as_str().unwrap(), original_output);
    }
}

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

#[test]
#[cfg(unix)]
fn context_fit_evicts_whole_oldest_turn_and_preserves_newest_pair() {
    let dir = tempfile::tempdir().unwrap();
    let wide = context_history_fixture(dir.path(), 4000, None, None);
    wide.require_success();
    assert_eq!(wide.requests.len(), 3);
    assert_eq!(
        tool_history_wire_order(&wide.requests[2]),
        [
            ("call", "old"),
            ("result", "old"),
            ("call", "new"),
            ("result", "new")
        ],
    );

    let mut expected = wide.requests[2].clone();
    expected["messages"]
        .as_array_mut()
        .unwrap()
        .retain(|message| {
            message["tool_call_id"] != "old" && message["tool_calls"][0]["id"] != "old"
        });
    let input_without_oldest = model_input_tokens(&expected);
    let input_before_newest = model_input_tokens(&wide.requests[1]);
    let window = input_without_oldest.max(input_before_newest) + 45 + 8;
    assert!(model_input_tokens(&wide.requests[2]) + 45 > window);

    let dir = tempfile::tempdir().unwrap();
    let narrow = context_history_fixture(dir.path(), window, None, None);
    narrow.require_success();
    assert_eq!(narrow.requests.len(), 3);
    assert_eq!(
        tool_history_wire_order(&narrow.requests[1]),
        [("call", "old"), ("result", "old")]
    );
    assert_eq!(
        tool_history_wire_order(&narrow.requests[2]),
        [("call", "new"), ("result", "new")]
    );
    assert_eq!(narrow.requests[2]["messages"], expected["messages"]);
    assert_eq!(narrow.requests[2]["tools"], expected["tools"]);
    assert!(narrow.events("history_compacted").is_empty());
    assert_provider_cap(&narrow.requests[2], 45, window);
}

#[test]
#[cfg(unix)]
fn protected_summary_overflow_does_not_send_or_recurse() {
    let dir = tempfile::tempdir().unwrap();
    let fitted = context_history_fixture(dir.path(), 4000, Some(5000), None);
    fitted.require_success();
    assert_eq!(fitted.requests.len(), 4);
    assert_eq!(fitted.events("history_compacted").len(), 1);
    assert_provider_cap(&fitted.requests[3], 37, 4000);
    let summary = &fitted.requests[2];
    assert!(
        summary["messages"]
            .to_string()
            .contains("compress the earlier part")
    );
    let pre_summary_total = fitted.requests[..2]
        .iter()
        .map(|request| model_input_tokens(request) + provider_cap(request))
        .max()
        .unwrap();
    // Leave some slack for benign adapter framing differences while forcing
    // the protected summary (which has its own longer system prompt) to fail.
    let window = pre_summary_total + 8;
    assert!(model_input_tokens(summary) + provider_cap(summary) > window);

    let strict_dir = tempfile::tempdir().unwrap();
    let protected = context_history_fixture(strict_dir.path(), window, Some(5000), None);
    assert!(!protected.status.success());
    assert_eq!(
        protected.requests.len(),
        2,
        "summary never reaches transport"
    );
    assert_eq!(protected.events("llm_response_received").len(), 2);
    for request in &protected.requests {
        assert!(model_input_tokens(request) + provider_cap(request) <= window);
    }
    assert!(protected.events("history_compacted").is_empty());
    assert_eq!(
        protected.events("node_finished")[0]["failure"]["kind"],
        "context_overflow"
    );
}

#[test]
#[cfg(unix)]
fn privacy_expansion_refuses_a_previously_fitting_summary() {
    const DELIMITERS: [&str; 2] = ["<task>", "</task>"];
    let pii = json!({"recognizers":[{
        "id":"summary_delimiters","kind":"regex","pattern":"<[/]?task>","action":"redact"
    }]});
    let run_case = |window, pii| {
        let dir = tempfile::tempdir().unwrap();
        context_history_fixture(dir.path(), window, Some(5000), pii)
    };
    let wide = run_case(4000, None);
    wide.require_success();
    assert_eq!(wide.requests.len(), 4);
    let window = model_input_tokens(&wide.requests[2]) + CONTEXT_HISTORY_RESERVE;

    let clean = run_case(window, None);
    clean.require_success();
    assert_eq!(clean.requests.len(), 4);
    assert_eq!(clean.events("history_compacted").len(), 1);
    assert_provider_cap(&clean.requests[2], CONTEXT_HISTORY_RESERVE, window);
    assert_eq!(
        model_input_tokens(&clean.requests[2]) + CONTEXT_HISTORY_RESERVE,
        window
    );
    let raw_prompt = summary_prompt_on_wire(&clean);
    for delimiter in DELIMITERS {
        assert_eq!(raw_prompt.matches(delimiter).count(), 1);
    }

    let expected_prompt = DELIMITERS
        .into_iter()
        .fold(raw_prompt.to_owned(), |prompt, delimiter| {
            prompt.replace(delimiter, "[REDACTED:REGEX]")
        });
    let mut expected_request = clean.requests[2].clone();
    assert_eq!(expected_request["messages"][1]["role"], "user");
    expected_request["messages"][1]["content"] = json!(expected_prompt);
    assert!(model_input_tokens(&expected_request) + CONTEXT_HISTORY_RESERVE > window);

    let refused = run_case(window, Some(pii.clone()));
    assert_refused_summary(&refused, &clean.requests[..2], window, &DELIMITERS);

    let expanded = run_case(4000, Some(pii));
    expanded.require_success();
    assert_eq!(expanded.requests.len(), 4);
    assert_provider_cap(&expanded.requests[2], CONTEXT_HISTORY_RESERVE, 4000);
    assert_eq!(summary_prompt_on_wire(&expanded), expected_prompt);
    expanded.excludes(&DELIMITERS);
}

#[cfg(unix)]
fn assert_refused_summary(refused: &Run, previous: &[Value], window: u64, delimiters: &[&str]) {
    assert!(!refused.status.success());
    assert_eq!(refused.requests, previous);
    for request in &refused.requests {
        assert_provider_cap(request, CONTEXT_HISTORY_RESERVE, window);
    }
    assert_eq!(refused.events("llm_request_started").len(), 2);
    assert_eq!(refused.events("llm_response_received").len(), 2);
    assert!(refused.events("llm_request_failed").is_empty());
    assert!(refused.events("history_compacted").is_empty());
    let finished = refused
        .envelopes
        .iter()
        .find(|envelope| envelope["event"]["type"] == "node_finished")
        .expect("context refusal finishes the node");
    assert_eq!(finished["schema_version"], 8);
    assert_eq!(finished["event"]["failure"]["kind"], "context_overflow");
    refused.excludes(delimiters);
}

#[test]
#[cfg(unix)]
fn selected_mcp_schema_must_pass_full_provider_egress_privacy_check() {
    const CANARY: &str = "schema-owner@example.test";
    for (privacy, omit_schema) in [(false, false), (true, false), (true, true)] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = mcp_plan(&upstream.url, dir.path(), "sensitive_schema");
        let tools = if omit_schema {
            json!([])
        } else {
            json!(["mcp.fake.echo"])
        };
        plan["middleware"]["context_budget"] = context(1500, 43);
        plan["middleware"]["context_budget"]["tools"] = tools;
        if privacy {
            plan["agents"]["a"]["middleware"]["pii"] = email_pii();
        }
        let result = run_with_options(
            upstream,
            &plan,
            vec![text("done", 4, 2)],
            dir.path(),
            RunOptions {
                excerpt_bytes: 96,
                ..RunOptions::default()
            },
        );
        assert_eq!(result.events("mcp_server_handshaked")[0]["tool_count"], 1);
        assert!(!dir.path().join("mcp.jsonl").exists());
        if privacy && !omit_schema {
            result.require_privacy_failure();
            assert!(
                result.requests.is_empty(),
                "blocked schema reached the provider"
            );
            assert!(result.llm_lifecycle().is_empty());
            result.excludes(&[CANARY]);
            continue;
        }

        result.require_success();
        assert_eq!(result.requests.len(), 1);
        if omit_schema {
            assert!(
                result.requests[0]["tools"]
                    .as_array()
                    .is_none_or(Vec::is_empty)
            );
            assert_provider_cap(&result.requests[0], 43, 1500);
            result.excludes(&[CANARY, "safe@example.test"]);
        } else {
            assert_sensitive_schema_on_wire(&result.requests[0], CANARY);
        }
    }
}

#[cfg(unix)]
fn assert_sensitive_schema_on_wire(request: &Value, canary: &str) {
    let function = &request["tools"][0]["function"];
    assert_eq!(function["name"], "mcp_fake_echo");
    assert_eq!(
        function["parameters"],
        json!({
            "type":"object",
            "properties":{"message":{
                "type":"string",
                "description":format!("{}{canary}", "Schema fixture ".repeat(12))
            }},
            "required":["message"]
        })
    );
}

#[test]
fn provider_rejection_pairs_with_sanitized_request_lifecycle() {
    for after_success in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(
            &upstream.url,
            if after_success { &["SetState"] } else { &[] },
        );
        plan["middleware"]["pii"] = email_pii();
        let mut replies = Vec::new();
        if after_success {
            plan["agents"]["a"]["policy"]["allow_context_writes"] = json!(true);
            let mut reply = tool(
                "before-rejection",
                "SetState",
                &json!({"key":"flag","value":true}),
            );
            reply["choices"][0]["message"]["content"] = json!("Safe tool setup");
            replies.push(reply);
        }
        replies.push(json!({"error":{"message":"provider-reply-canary@example.test"}}));
        let result = run(upstream, &plan, replies, dir.path());
        assert!(!result.status.success());
        assert_eq!(result.requests.len(), 1 + usize::from(after_success));
        let events = result.llm_lifecycle();
        let (start, failure) = match events.as_slice() {
            [start, failure] if !after_success => (*start, *failure),
            [first_start, response, start, failure] if after_success => {
                assert_eq!(first_start["type"], "llm_request_started");
                assert_eq!(response["type"], "llm_response_received");
                for field in ["run_id", "node_id"] {
                    assert_eq!(first_start[field], response[field]);
                    assert_eq!(response[field], start[field]);
                }
                assert_eq!(response["content_excerpt"], "Safe tool setup");
                (*start, *failure)
            },
            _ => panic!("unexpected request lifecycle: {events:?}"),
        };
        assert_eq!(start["type"], "llm_request_started");
        assert_eq!(failure["type"], "llm_request_failed");
        for field in ["run_id", "node_id", "provider", "model"] {
            assert_eq!(start[field], failure[field]);
        }
        assert_eq!(start["run_id"], result.events("run_started")[0]["run_id"]);
        assert_eq!(start["node_id"], "a#1");
        assert_eq!(start["provider"], "openai");
        assert_eq!(start["model"], MODEL);
        assert_eq!(start["prompt_excerpt"], "Synthetic task [REDACTED:EMAIL]");
        assert_eq!(start["system_excerpt"], "Synthetic runtime fixture.");
        assert_eq!(
            failure["failure"],
            json!({
                "kind":"api_error","status":400,
                "body_excerpt":r#"{"error":{"message":"[REDACTED:EMAIL]"}}"#
            })
        );
        result.excludes(&["safe@example.test", "provider-reply-canary@example.test"]);
    }
}

const SPLIT_EMAIL_EXCERPT_CAP: u32 = 96;

struct SplitEmailExcerpt {
    left: &'static str,
    right: &'static str,
    prefix: String,
    raw: String,
}

impl SplitEmailExcerpt {
    fn new(label: &str, left: &'static str, right: &'static str) -> Self {
        let pad = SPLIT_EMAIL_EXCERPT_CAP as usize - '…'.len_utf8() - left.len() - label.len() - 2;
        let prefix = format!("{label} {} ", "x".repeat(pad));
        let raw = format!("{prefix}{left}{right} keep");
        Self {
            left,
            right,
            prefix,
            raw,
        }
    }

    fn assert_excerpt(&self, excerpt: &Value, content: &Value, protect: bool) {
        let excerpt = excerpt.as_str().unwrap();
        if protect {
            let expected = format!("{}[REDACTED:EMAIL] keep", self.prefix);
            assert_eq!(excerpt, expected);
            assert_eq!(content, &expected);
            assert!(excerpt.len() <= SPLIT_EMAIL_EXCERPT_CAP as usize);
        } else {
            assert_eq!(excerpt, format!("{}{}…", self.prefix, self.left));
            assert_eq!(excerpt.len(), SPLIT_EMAIL_EXCERPT_CAP as usize);
            assert_eq!(content, &self.raw);
        }
    }
}

#[test]
fn ordinary_request_redacts_prompt_and_system_before_the_event_excerpt_cap() {
    let prompt = SplitEmailExcerpt::new(
        "prompt fixture",
        "event-prompt-split-left-unique",
        "@event-prompt-right.example.test",
    );
    let system = SplitEmailExcerpt::new(
        "system fixture",
        "event-system-split-left-unique",
        "@event-system-right.example.test",
    );
    let reply = SplitEmailExcerpt::new(
        "response fixture",
        "event-response-split-left-unique",
        "@event-response-right.example.test",
    );
    for protect in [false, true] {
        let result = run_excerpt_fixture(&prompt.raw, &system.raw, &reply.raw, protect);
        result.require_success();
        assert_eq!(result.requests.len(), 1);
        let [start, response]: [&Value; 2] = result.llm_lifecycle().try_into().unwrap();
        assert_eq!(start["type"], "llm_request_started");
        assert_eq!(response["type"], "llm_response_received");
        assert_eq!(start["run_id"], response["run_id"]);
        assert_eq!(start["node_id"], response["node_id"]);
        let [system_msg, prompt_msg] = result.requests[0]["messages"]
            .as_array()
            .unwrap()
            .as_slice()
        else {
            panic!("ordinary request must carry one system and one user message");
        };
        prompt.assert_excerpt(&start["prompt_excerpt"], &prompt_msg["content"], protect);
        system.assert_excerpt(&start["system_excerpt"], &system_msg["content"], protect);
        reply.assert_excerpt(
            &response["content_excerpt"],
            &result.output()["text"],
            protect,
        );
        if protect {
            result.excludes(&[
                prompt.left,
                prompt.right,
                system.left,
                system.right,
                reply.left,
                reply.right,
            ]);
        }
    }
}

fn run_excerpt_fixture(prompt: &str, system: &str, reply: &str, protect: bool) -> Run {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &[]);
    plan["agents"]["a"]["system"] = json!(system);
    if protect {
        plan["middleware"]["pii"] = email_pii();
    }
    run_with_options(
        upstream,
        &plan,
        vec![text(reply, 4, 2)],
        dir.path(),
        RunOptions {
            task: prompt,
            excerpt_bytes: SPLIT_EMAIL_EXCERPT_CAP,
            ..RunOptions::default()
        },
    )
}

#[test]
fn configured_block_refuses_mutable_provider_prompt_before_lifecycle() {
    const CANARY: &str = "blocked-request@example.test";
    let task = format!("Use synthetic task {CANARY}");
    let dir = tempfile::tempdir().unwrap();
    for protect in [false, true] {
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &[]);
        if protect {
            plan["middleware"]["pii"] = json!({"recognizers":[{
                "id":"block_request_email","kind":"email","action":"block"
            }]});
        }
        let result = run_with_options(
            upstream,
            &plan,
            vec![text("done", 4, 2)],
            dir.path(),
            RunOptions {
                task: &task,
                ..RunOptions::default()
            },
        );
        if protect {
            result.require_privacy_failure();
            assert!(result.requests.is_empty());
            assert!(result.llm_lifecycle().is_empty());
            result.excludes(&[CANARY]);
        } else {
            result.require_success();
            assert_eq!(result.requests.len(), 1);
            assert_eq!(result.requests[0]["messages"][1]["content"], task);
            assert_eq!(
                result.events("llm_request_started")[0]["prompt_excerpt"],
                task
            );
        }
    }
}

const PRIVATE_FETCH_HOST: &str = "privacy-host-canary.test";
const PRIVATE_FETCH_PATTERN: &str = r"privacy-host-canary\.test";

fn host_privacy(id: &str, pattern: &str) -> Value {
    json!({"recognizers":[{
        "id":id, "kind":"regex", "action":"redact", "pattern":pattern
    }]})
}

fn refused_url() -> Value {
    json!({"url":format!("http://{PRIVATE_FETCH_HOST}/start")})
}

#[test]
fn root_pipeline_privacy_precedes_initial_domain_denial() {
    assert_root_fetch_privacy(PRIVATE_FETCH_PATTERN, None, true);
}

#[test]
fn root_enforces_its_own_privacy_rule() {
    assert_root_fetch_privacy(
        "pipeline-only-canary",
        Some(host_privacy("root_destination", PRIVATE_FETCH_PATTERN)),
        true,
    );
}

#[test]
fn root_privacy_replaces_pipeline_rules() {
    assert_root_fetch_privacy(
        PRIVATE_FETCH_PATTERN,
        Some(host_privacy("root_destination", "unrelated-canary")),
        false,
    );
}

fn assert_root_fetch_privacy(pipeline_pattern: &str, root_privacy: Option<Value>, protects: bool) {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &["WebFetch"]);
    plan["agents"]["a"]["policy"]["allowed_domains"] = json!(["allowed.test"]);
    plan["middleware"]["pii"] = host_privacy("pipeline_destination", pipeline_pattern);
    if let Some(pii) = root_privacy {
        plan["agents"]["a"]["middleware"]["pii"] = pii;
    }

    let result = run(
        upstream,
        &plan,
        vec![
            tool("fetch", "WebFetch", &refused_url()),
            text("root done", 4, 2),
        ],
        dir.path(),
    );

    if !protects {
        result.require_success();
        assert_eq!(result.output()["text"], "root done");
        assert_eq!(result.requests.len(), 2);
        let denials = result.events("tool_denied");
        assert_eq!(denials.len(), 1);
        assert!(
            denials[0]["reason"]
                .as_str()
                .unwrap()
                .contains("allowed_domains"),
            "{denials:?}"
        );
        return;
    }
    assert!(!result.status.success(), "{}", result.stdout);
    assert_eq!(result.requests.len(), 1);
    let node_finished = result.events("node_finished");
    assert_eq!(node_finished.len(), 1);
    assert_eq!(node_finished[0]["failure"]["kind"], "privacy_blocked");
    assert!(
        result.stderr.contains("privacy policy"),
        "{}",
        result.stderr
    );
    assert_eq!(result.events("tool_call_recorded").len(), 0);
    result.excludes(&[PRIVATE_FETCH_HOST]);
}

#[test]
fn child_inherits_pipeline_policy_instead_of_parent_override() {
    assert_child_fetch_privacy(PRIVATE_FETCH_PATTERN, "parent-only-canary", None, true);
}

#[test]
fn child_can_disable_pipeline_privacy() {
    assert_child_fetch_privacy(
        PRIVATE_FETCH_PATTERN,
        PRIVATE_FETCH_PATTERN,
        Some(json!(false)),
        false,
    );
}

#[test]
fn child_privacy_replaces_pipeline_rules() {
    assert_child_fetch_privacy(
        PRIVATE_FETCH_PATTERN,
        PRIVATE_FETCH_PATTERN,
        Some(host_privacy("child_destination", "unrelated-canary")),
        false,
    );
}

#[test]
fn child_enforces_its_own_privacy_rule() {
    assert_child_fetch_privacy(
        "pipeline-only-canary",
        "parent-only-canary",
        Some(host_privacy("child_destination", PRIVATE_FETCH_PATTERN)),
        true,
    );
}

fn assert_child_fetch_privacy(
    pipeline_pattern: &str,
    parent_pattern: &str,
    child_privacy: Option<Value>,
    protects: bool,
) {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &["subagent.child"]);
    plan["middleware"]["pii"] = host_privacy("pipeline_destination", pipeline_pattern);

    let mut child = plan["agents"]["a"].clone();
    child["allowed_tools"] = json!(["WebFetch"]);
    child["policy"]["allowed_domains"] = json!(["allowed.test"]);
    if let Some(pii) = child_privacy {
        child["middleware"]["pii"] = pii;
    }
    plan["agents"]["child"] = child;
    plan["agents"]["a"]["policy"]["max_subagent_depth"] = json!(1);
    plan["agents"]["a"]["middleware"]["pii"] = host_privacy("parent_destination", parent_pattern);

    let mut replies = vec![
        tool(
            "delegate",
            "subagent_child",
            &json!({"prompt":"check destination"}),
        ),
        tool("fetch", "WebFetch", &refused_url()),
    ];
    if protects {
        replies.push(text("parent done", 4, 2));
    } else {
        replies.push(text("child done", 4, 2));
    }
    replies.push(text("parent done", 4, 2));
    let result = run(upstream, &plan, replies, dir.path());

    result.require_success();
    assert_eq!(result.output()["text"], "parent done");
    if protects {
        assert_eq!(result.requests.len(), 3);
        let failures = result.events("subagent_failed");
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0]["child_agent"], "child");
        assert!(failures[0]["error"].as_str().unwrap().contains("privacy"));
        assert!(result.events("tool_denied").is_empty());
        result.excludes(&[PRIVATE_FETCH_HOST]);
    } else {
        assert_eq!(result.requests.len(), 4);
        assert_eq!(result.events("subagent_completed").len(), 1);
        let denials = result.events("tool_denied");
        assert_eq!(denials.len(), 1);
        assert!(
            denials[0]["reason"]
                .as_str()
                .unwrap()
                .contains("allowed_domains"),
            "{denials:?}"
        );
        assert!(
            result.requests[2]["messages"]
                .to_string()
                .contains("allowed_domains")
        );
    }
}

#[test]
fn context_fit_retains_or_evicts_complete_multi_call_turns() {
    const RESERVE: u64 = 45;
    let dir = tempfile::tempdir().unwrap();
    let turns = write_multi_call_read_files(dir.path());
    let calls = turns.each_ref().map(|turn| {
        let batch = turn
            .each_ref()
            .map(|(id, path, _)| tool_call(id, "Read", &json!({"path": path})));
        json!(batch)
    });
    let run_case = |window| run_multi_call_read_fixture(dir.path(), window, RESERVE, &calls);

    let wide = run_case(4000);
    wide.require_success();
    assert_eq!(wide.requests.len(), 3);
    let prefix_len = wide.requests[0]["messages"].as_array().unwrap().len();
    let full = &wide.requests[2];
    let history = &full["messages"].as_array().unwrap()[prefix_len..];
    assert_eq!(history.len(), 6);
    for (index, group) in history.as_chunks::<3>().0.iter().enumerate() {
        assert_eq!(
            group[0],
            json!({"role":"assistant","content":"","tool_calls":calls[index]})
        );
        for (result, (id, _, content)) in group[1..].iter().zip(&turns[index]) {
            assert_eq!(
                result,
                &json!({"role":"tool","tool_call_id":id,"content":content})
            );
        }
    }

    let window = model_input_tokens(full) + RESERVE - 1;
    for request in &wide.requests[..2] {
        assert!(model_input_tokens(request) + RESERVE <= window);
    }
    assert_incomplete_older_turns_fit(full, prefix_len, RESERVE, window);
    let mut expected = full.clone();
    expected["messages"]
        .as_array_mut()
        .unwrap()
        .drain(prefix_len..prefix_len + 3);

    let narrow = run_case(window);
    narrow.require_success();
    assert_eq!(narrow.requests.len(), 3);
    assert_eq!(narrow.requests[2]["messages"], expected["messages"]);
    assert_eq!(narrow.requests[2], expected);
    assert_eq!(narrow.requests[..2], wide.requests[..2]);
    assert!(narrow.events("history_compacted").is_empty());
    for request in &narrow.requests {
        assert_provider_cap(request, RESERVE, window);
    }
}

type ReadCall = (&'static str, &'static str, String);

fn write_multi_call_read_files(dir: &Path) -> [[ReadCall; 2]; 2] {
    let turns = [
        [
            ("old-left", "old-left.txt", "old left evidence\n".repeat(10)),
            (
                "old-right",
                "old-right.txt",
                "old right evidence\n".repeat(10),
            ),
        ],
        [
            ("new-left", "new-left.txt", "new left evidence\n".repeat(20)),
            (
                "new-right",
                "new-right.txt",
                "new right evidence\n".repeat(20),
            ),
        ],
    ];
    for (_, path, content) in turns.iter().flatten() {
        std::fs::write(dir.join(path), content).unwrap();
    }
    turns
}

fn run_multi_call_read_fixture(dir: &Path, window: u64, reserve: u64, calls: &[Value; 2]) -> Run {
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &["Read"]);
    plan["agents"]["a"]["policy"]["roots"] = json!([dir]);
    plan["middleware"]["context_budget"] = context(window, reserve);
    let mut replies = calls
        .iter()
        .map(|batch| {
            response(
                &json!({"role":"assistant","content":null,"tool_calls":batch}),
                "tool_calls",
                4,
                2,
            )
        })
        .collect::<Vec<_>>();
    replies.push(text("done", 4, 2));
    run(upstream, &plan, replies, dir)
}

fn assert_incomplete_older_turns_fit(full: &Value, prefix_len: usize, reserve: u64, window: u64) {
    // Either incomplete older batch would fit. The runtime must drop both pairs together.
    for removed in [0, 1] {
        let mut partial = full.clone();
        let messages = partial["messages"].as_array_mut().unwrap();
        messages.remove(prefix_len + 1 + removed);
        messages[prefix_len]["tool_calls"]
            .as_array_mut()
            .unwrap()
            .remove(removed);
        assert!(model_input_tokens(&partial) + reserve <= window);
    }
}

#[test]
#[cfg(unix)]
fn paid_summary_keeps_compressible_read_result_verbatim() {
    const WINDOW: u64 = 1500;
    const RESERVE: u64 = 29;
    let dir = tempfile::tempdir().unwrap();
    let raw = "INFO production scheduler checked worker availability\n".repeat(14);
    let newest = "newer local evidence\n".repeat(18);
    std::fs::write(dir.path().join("read-history.log"), &raw).unwrap();
    std::fs::write(dir.path().join("read-current.txt"), &newest).unwrap();

    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &["Read"]);
    configure_paid_summary(&mut plan);
    plan["agents"]["a"]["policy"]["roots"] = json!([dir.path()]);
    plan["middleware"]["context_budget"] = context(WINDOW, RESERVE);
    plan["middleware"]["compression"] = json!({});
    let result = run(
        upstream,
        &plan,
        vec![
            tool("older-read", "Read", &json!({"path":"read-history.log"})),
            tool("newer-read", "Read", &json!({"path":"read-current.txt"})),
            text("summary body keeps prior decision", 7, 3),
            text("done", 5, 1),
        ],
        dir.path(),
    );
    result.require_success();
    assert_eq!(result.requests.len(), 4);
    assert_eq!(tool_result(&result.requests[1], "older-read"), raw);
    let summary = summary_prompt_on_wire(&result);
    assert!(summary.contains(r#"TOOL CALL older-read Read({"path":"read-history.log"})"#));
    let (_, flattened_result) = summary.split_once("TOOL RESULT older-read:\n").unwrap();
    let (contents, _) = flattened_result.split_once("\n\n</turns>").unwrap();
    assert_eq!(contents, raw);
    assert_eq!(tool_result(&result.requests[3], "newer-read"), newest);
    assert_eq!(result.events("history_compacted").len(), 1);
    assert_provider_cap(&result.requests[2], RESERVE, WINDOW);
}

#[test]
#[cfg(unix)]
fn privacy_blocks_a_matched_unknown_tool_name_before_dispatch() {
    const UNKNOWN_NAME: &str = "unknown_u8_private_73106";
    for protect in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["Bash"]);
        if protect {
            plan["middleware"]["pii"] = json!({"recognizers":[{
                "id":"private_tool_name","kind":"regex",
                "pattern":format!("^{UNKNOWN_NAME}$"),"action":"redact"
            }]});
        }
        let marker = dir.path().join("unexpected-effect");
        let args = marker_command(&marker);
        let mut reply = tool("unknown-call", UNKNOWN_NAME, &args);
        reply["choices"][0]["message"]["tool_calls"]
            .as_array_mut()
            .unwrap()
            .push(tool_call("allowed-call", "Bash", &args));

        let result = run(upstream, &plan, vec![reply], dir.path());
        assert!(!result.status.success());
        assert_eq!(result.requests.len(), 1);
        assert_eq!(result.requests[0]["tools"][0]["function"]["name"], "Bash");
        assert!(!marker.exists());
        assert!(result.events("tool_call_recorded").is_empty());
        assert_eq!(result.events("tool_denied").len(), usize::from(!protect));
        assert_unknown_tool_failure(&result, UNKNOWN_NAME, protect);
        if !protect {
            let upstream = Upstream::start();
            plan["agents"]["a"]["base_url"] = json!(upstream.url);
            let allowed = run(
                upstream,
                &plan,
                vec![tool("allowed-call", "Bash", &args), text("done", 4, 2)],
                dir.path(),
            );
            allowed.require_success();
            assert!(
                marker.is_file(),
                "the allowed call performs the fixture effect"
            );
        }
    }
}

#[cfg(unix)]
fn assert_unknown_tool_failure(result: &Run, name: &str, protect: bool) {
    let finished = result.events("run_finished");
    assert_eq!(finished[0]["ok"], false);
    assert_eq!(finished[0]["error"]["kind"], "exception");
    assert!(result.stderr.contains("run failed:"));
    assert!(
        result
            .stderr
            .contains("built client for overridden endpoint")
    );

    if protect {
        result.require_privacy_failure();
        result.excludes(&[name]);
    } else {
        let failure = &result.events("node_finished")[0]["failure"];
        assert_eq!(failure["kind"], "tool_denied");
        assert_eq!(failure["tool_name"], name);
        assert_eq!(failure["reason_code"], "not_listed");
        let reason = format!("tool `{name}` was denied");
        assert!(
            finished[0]["error"]["message"]
                .as_str()
                .unwrap()
                .contains(&reason)
        );
        assert!(result.stderr.contains(&reason));
    }
}

#[cfg(unix)]
fn write_bash_fixture_executable(dir: &Path, name: &str, source: &str) {
    use std::os::unix::fs::PermissionsExt as _;

    let executable = dir.join(name);
    std::fs::write(&executable, source).unwrap();
    std::fs::set_permissions(executable, std::fs::Permissions::from_mode(0o700)).unwrap();
}

#[cfg(unix)]
const CARGO_FAILURE_FIXTURE: &str = r#"#!/usr/bin/python3
import sys
assert sys.argv[1:] == ["test"]
with open("cargo-invocations", "a") as count:
    count.write("ran\n")
print("running 20001 tests")
for i in range(20000):
    print(f"test fixture::passing_case_{i} ... ok")
    print(f"   Compiling synthetic_fixture_{i} v0.1.0", file=sys.stderr)
print("""test fixture::stdout_assertion ... FAILED

failures:

---- fixture::stdout_assertion stdout ----
thread 'fixture::stdout_assertion' panicked at tests/stdout_fixture.rs:41:9:
assertion failed: stdout marker

failures:
    fixture::stdout_assertion

test result: FAILED. 20000 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s""")
print("""    Finished `test` profile [unoptimized + debuginfo] target(s) in 0.01s
     Running unittests src/lib.rs (target/debug/deps/0000000000000000)
thread 'fixture::stderr_assertion' panicked at tests/stderr_fixture.rs:73:5:
assertion failed: stderr marker
error: test failed, to rerun pass `--lib`""", file=sys.stderr)
sys.exit(101)
"#;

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

#[test]
#[cfg(unix)]
fn literal_cargo_projection_retains_both_failure_tails_within_model_cap() {
    let dir = tempfile::tempdir().unwrap();
    write_bash_fixture_executable(dir.path(), "cargo", CARGO_FAILURE_FIXTURE);
    let result = cargo_with_middleware(dir.path(), "cargo test", 1000, None);
    result.require_success();
    let count = dir.path().join("cargo-invocations");
    assert_eq!(std::fs::read_to_string(&count).unwrap(), "ran\n");
    let projected = tool_result(&result.requests[1], "cargo-check");
    assert!(projected.len() <= 1000);
    for evidence in [
        "exit_code: 101",
        "fixture::stdout_assertion",
        "tests/stdout_fixture.rs:41:9",
        "assertion failed: stdout marker",
        "fixture::stderr_assertion",
        "tests/stderr_fixture.rs:73:5",
        "assertion failed: stderr marker",
    ] {
        assert!(
            projected.contains(evidence),
            "missing {evidence} in {projected}"
        );
    }

    let nonliteral = cargo_with_middleware(dir.path(), "command cargo test", 1000, None);
    nonliteral.require_success();
    assert_eq!(std::fs::read_to_string(&count).unwrap(), "ran\nran\n");
    let fallback = tool_result(&nonliteral.requests[1], "cargo-check");
    assert!(fallback.len() <= 1000, "{fallback}");
    assert!(fallback.contains("exit_code: 101"));
    assert!(fallback.contains("fixture::passing_case_0"), "{fallback}");
    assert!(
        !fallback.contains("tests/stdout_fixture.rs:41:9"),
        "{fallback}"
    );
    assert!(
        !fallback.contains("tests/stderr_fixture.rs:73:5"),
        "{fallback}"
    );

    let tiny = cargo_with_middleware(dir.path(), "cargo test", 128, None);
    tiny.require_success();
    assert_eq!(std::fs::read_to_string(&count).unwrap(), "ran\nran\nran\n");
    let omission = tool_result(&tiny.requests[1], "cargo-check");
    assert!(omission.len() <= 128, "{omission}");
    assert!(omission.contains("101"), "{omission}");
    assert!(
        omission.contains("evidence") && omission.contains("cap"),
        "{omission}"
    );

    let disabled = bash_fixture(dir.path(), "cargo test", 1000, json!({}));
    disabled.require_success();
    assert_eq!(
        std::fs::read_to_string(&count).unwrap(),
        "ran\nran\nran\nran\n"
    );
    let unprojected = tool_result(&disabled.requests[1], "cargo-check");
    assert_eq!(unprojected, fallback);
    assert_ne!(unprojected, projected);
}

#[test]
#[cfg(unix)]
fn bash_redacts_cross_row_matches_before_projecting_complete_captures() {
    const DROPPED: &str = "CROSS_ROW_DROPPED";
    const RETAINED: &str = "CROSS_ROW_RETAINED";
    let dir = tempfile::tempdir().unwrap();
    write_bash_fixture_executable(
        dir.path(),
        "cargo",
        r#"#!/usr/bin/python3
import sys

assert sys.argv[1:] == ["test"]
print("running 1 test\ntest fixture::passes ... ok")
print("test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s")
for i in range(16):
    print(f"   Compiling synthetic_fixture_{i} v0.1.0", file=sys.stderr)
print("   Compiling CROSS_ROW_DROPPED v0.1.0", file=sys.stderr)
print("    Finished CROSS_ROW_RETAINED safe cargo detail", file=sys.stderr)
print("     Running unittests src/lib.rs", file=sys.stderr)
"#,
    );
    let fallback = cargo_with_middleware(dir.path(), "command cargo test", 2048, None);
    fallback.require_success();
    let raw = tool_result(&fallback.requests[1], "cargo-check");
    assert!(raw.contains(&format!("{DROPPED} v0.1.0\n    Finished {RETAINED}")));
    assert!(!raw.contains("progress rows omitted"));

    let unmasked = cargo_with_middleware(dir.path(), "cargo test", 2048, None);
    unmasked.require_success();
    let raw_projection = tool_result(&unmasked.requests[1], "cargo-check");
    assert!(raw_projection.contains("[17 compilation progress rows omitted]"));
    assert!(raw_projection.contains(RETAINED));
    assert!(!raw_projection.contains(DROPPED));

    let pii = json!({"recognizers":[{
        "id":"complete_cargo_match","kind":"regex","action":"redact",
        "pattern":r"CROSS_ROW_DROPPED v0\.1\.0\n    Finished CROSS_ROW_RETAINED"
    }]});
    let protected = cargo_with_middleware(dir.path(), "cargo test", 2048, Some(pii));
    protected.require_success();
    let wire = tool_result(&protected.requests[1], "cargo-check");
    let recorded = protected.events("tool_call_recorded");
    assert_eq!(recorded[0]["call_id"], "cargo-check");
    let excerpt = recorded[0]["output_excerpt"].as_str().unwrap();
    for boundary in [wire, excerpt] {
        for safe in [
            "exit_code: 0",
            "1 passed; 0 failed",
            "[16 compilation progress rows omitted]",
            "[REDACTED:REGEX] safe cargo detail",
            "Running unittests src/lib.rs",
        ] {
            assert!(boundary.contains(safe), "missing {safe} in {boundary}");
        }
        assert!(boundary.len() <= 2048);
    }
    protected.excludes(&[DROPPED, RETAINED]);
}

#[cfg(unix)]
const SPLIT_BASH_FIXTURE: &str = r#"#!/usr/bin/python3
import os
from pathlib import Path
import signal
import sys

assert sys.argv[1:] in [[], ["test"], ["timeout"], ["short-timeout"]]
stream = Path("stream.txt").read_text()
assert stream in {"stdout", "stderr"}
if sys.argv[1:] == ["short-timeout"]:
    assert stream == "stdout"
    print("complete-sibling sibling-canary@example.test", file=sys.stderr, flush=True)
    os.close(2)
    print("ordinary-short-timeout-row\nTIMEOUT_PARTIAL", flush=True)
    signal.pause()
prefix_size = 256 * 1024
tail_size = 32 * 1024
head_left = b"CANARY_HEAD_LEFT"
tail_right = b"TAIL_RIGHT"
title = b"retained-prefix"
stdout_failure = b"""test fixture::gap_test ... FAILED

failures:

---- fixture::gap_test stdout ----
thread 'fixture::gap_test' panicked at tests/split_pipe.rs:73:5:
assertion failed: projection-tail-evidence

failures:
    fixture::gap_test

test result: FAILED. 14000 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
"""
stderr_failure = b"""    Finished `test` profile [unoptimized + debuginfo] target(s) in 0.01s
     Running tests/split_pipe.rs (target/debug/deps/split_pipe) stderr-fixture-routine-row
thread 'fixture::gap_test' panicked at tests/split_pipe.rs:73:5:
assertion failed: projection-tail-evidence
error: test failed, to rerun pass `--lib`
"""
if stream == "stdout":
    start, end = b"test ", b" ... ok\n"
    header = b"running 14001 tests\n" + start + title + end
    failure = stdout_failure
    sibling = b"complete-sibling sibling-canary@example.test\n"
else:
    start, end = b"   Compiling ", b" v0.1.0\n"
    header = start + title + end
    failure = stderr_failure
    sibling = b"running 1 test\n" + stdout_failure.replace(
        b"projection-tail-evidence", b"complete-sibling sibling-canary@example.test"
    ).replace(b"14000 passed", b"0 passed")

routine = start + b"routine_fixture_case" + end
head_rows, head_pad = divmod(
    prefix_size - len(header) - len(head_left) - len(start), len(routine)
)
head = header + routine * head_rows + start + b"p" * head_pad + head_left
tail_row = tail_right + end
tail_rows, tail_pad = divmod(
    tail_size - len(tail_row) - len(failure) - len(start) - len(end), len(routine)
)
tail = tail_row + routine * tail_rows + start + b"t" * tail_pad + end + failure
gap_rows = 14000 - (head_rows + tail_rows + 4)
out = head + b"HEAD_RIGHT" + end + routine * gap_rows + start + b"CANARY_TAIL_LEFT" + tail
assert out[prefix_size-len(head_left):prefix_size] == head_left
assert out[-tail_size:-tail_size+len(tail_right)] == tail_right
assert len(tail) == tail_size
if stream == "stdout":
    assert out.count(end) == 14000
    sys.stdout.buffer.write(out)
    sys.stderr.buffer.write(sibling)
else:
    sys.stdout.buffer.write(sibling)
    sys.stderr.buffer.write(out)
if sys.argv[1:] == ["timeout"]:
    sys.stdout.flush()
    sys.stderr.flush()
    os.close(2 if stream == "stdout" else 1)
    signal.pause()
sys.exit(101)
"#;

#[cfg(unix)]
fn split_stream_policy() -> Value {
    let mut pii = email_pii();
    pii["recognizers"].as_array_mut().unwrap().push(json!({
        "id":"split_case","kind":"regex","action":"redact",
        "pattern":"CANARY_(HEAD_LEFTHEAD_RIGHT|TAIL_LEFTTAIL_RIGHT)|TIMEOUT_PARTIAL_END"
    }));
    pii
}

#[cfg(unix)]
fn assert_only_stream_omission(feedback: &str, stream: &str) {
    let (header, body) = feedback.split_once("\nstdout:\n").expect("stdout section");
    let (stdout, stderr) = body.split_once("\nstderr:\n").expect("stderr section");
    let suppressed = if stream == "stdout" { stdout } else { stderr };
    let mut lines = suppressed.lines().filter(|line| !line.trim().is_empty());
    if let Some(omission) = lines.next() {
        assert!(omission.contains("omitted"), "{feedback}");
        assert!(lines.next().is_none(), "{feedback}");
    } else {
        assert!(
            header
                .lines()
                .any(|line| line.contains(stream) && line.contains("omitted")),
            "{feedback}"
        );
    }
}

#[cfg(unix)]
fn inspect_split_stream(cwd: &Path, stream: &str) {
    std::fs::write(cwd.join("stream.txt"), stream).unwrap();
    let prefix = cargo_with_middleware(
        cwd,
        "/usr/bin/python3 split.py",
        SPLIT_PIPE_RENDER_CAP,
        None,
    );
    prefix.require_success();
    let output = tool_result(&prefix.requests[1], "cargo-check");
    assert!(output.contains("retained-prefix") && output.contains("CANARY_HEAD_LEFT"));
    assert!(output.contains("sibling-canary@example.test"));
    assert!(output.contains("routine_fixture_case"));

    for command in ["/usr/bin/python3 split.py", "cargo test"] {
        let protected = cargo_with_middleware(
            cwd,
            command,
            SPLIT_PIPE_RENDER_CAP,
            Some(split_stream_policy()),
        );
        protected.require_success();
        let output = tool_result(&protected.requests[1], "cargo-check");
        let completed = protected.events("tool_call_recorded");
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0]["call_id"], "cargo-check");
        let excerpt = completed[0]["output_excerpt"].as_str().unwrap();
        for feedback in [output, excerpt] {
            assert!(feedback.contains("complete-sibling [REDACTED:EMAIL]"));
            assert!(
                feedback.lines().any(|line| line == "exit_code: 101"),
                "{feedback}"
            );
            assert!(
                feedback
                    .lines()
                    .any(|line| line.contains(stream) && line.contains("omitted")),
                "missing {stream} omission metadata in {feedback}"
            );
            assert_only_stream_omission(feedback, stream);
        }
        protected.excludes(&[
            "CANARY_HEAD_LEFT",
            "HEAD_RIGHT",
            "CANARY_TAIL_LEFT",
            "TAIL_RIGHT",
            "retained-prefix",
            "routine_fixture_case",
            "projection-tail-evidence",
            "running 14001 tests",
            "stderr-fixture-routine-row",
            "sibling-canary@example.test",
        ]);
    }

    assert_split_stream_projects_without_privacy(cwd);
}

#[cfg(unix)]
fn assert_split_stream_projects_without_privacy(cwd: &Path) {
    let projection = cargo_with_middleware(cwd, "cargo test", 1000, None);
    projection.require_success();
    let output = tool_result(&projection.requests[1], "cargo-check");
    assert!(output.contains("projection-tail-evidence"), "{output}");
    assert!(output.contains("tests/split_pipe.rs:73:5"), "{output}");
    assert!(
        output.contains("partial boundary lines excluded"),
        "{output}"
    );
}

#[test]
#[cfg(unix)]
fn bash_suppresses_real_incomplete_streams_with_and_without_projection() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("split.py"), SPLIT_BASH_FIXTURE).unwrap();
    write_bash_fixture_executable(dir.path(), "cargo", SPLIT_BASH_FIXTURE);
    for stream in ["stdout", "stderr"] {
        inspect_split_stream(dir.path(), stream);
    }
}

#[test]
#[cfg(unix)]
fn bash_timeout_suppresses_the_incomplete_stream_and_keeps_its_complete_sibling() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("split.py"), SPLIT_BASH_FIXTURE).unwrap();
    std::fs::write(dir.path().join("stream.txt"), "stdout").unwrap();
    for (mode, row, partial) in [
        ("timeout", "running 14001 tests", "CANARY_HEAD_LEFT"),
        (
            "short-timeout",
            "ordinary-short-timeout-row",
            "TIMEOUT_PARTIAL",
        ),
    ] {
        for protect in [false, true] {
            let upstream = Upstream::start();
            let mut plan = spec(&upstream.url, &["Bash"]);
            plan["agents"]["a"]["policy"]["max_tool_output_bytes"] = json!(SPLIT_PIPE_RENDER_CAP);
            if protect {
                plan["middleware"]["pii"] = split_stream_policy();
            }
            let result = run(
                upstream,
                &plan,
                vec![
                    tool(
                        "timed-out",
                        "Bash",
                        &json!({"command":format!("exec /usr/bin/python3 split.py {mode}"),"timeout_secs":2}),
                    ),
                    text("done", 4, 2),
                ],
                dir.path(),
            );
            result.require_success();
            assert_bash_timeout_feedback(&result, protect, row, partial);
        }
    }
}

#[cfg(unix)]
fn assert_bash_timeout_feedback(result: &Run, protect: bool, row: &str, partial: &str) {
    assert_eq!(result.requests.len(), 2);
    assert!(
        result
            .stderr
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .any(|record| {
                record["fields"]["tool.name"] == "Bash"
                    && record["fields"]["error.kind"] == "timeout"
            })
    );
    let output = tool_result(&result.requests[1], "timed-out");
    let recorded = result.events("tool_call_recorded");
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0]["call_id"], "timed-out");
    let excerpt = recorded[0]["output_excerpt"].as_str().unwrap();
    for feedback in [output, excerpt] {
        assert!(feedback.contains("timed out"), "{feedback}");
        if protect {
            assert!(
                feedback.contains("stdout") && feedback.contains("omitted"),
                "{feedback}"
            );
            assert!(
                feedback.contains("complete-sibling [REDACTED:EMAIL]"),
                "{feedback}"
            );
            assert_only_stream_omission(feedback, "stdout");
        } else {
            assert!(feedback.contains(row));
            assert!(feedback.contains(partial));
            assert!(feedback.contains("complete-sibling sibling-canary@example.test"));
        }
    }
    if protect {
        result.excludes(&[
            "CANARY_HEAD_LEFT",
            "HEAD_RIGHT",
            "CANARY_TAIL_LEFT",
            "TAIL_RIGHT",
            "retained-prefix",
            "routine_fixture_case",
            "projection-tail-evidence",
            row,
            partial,
            "sibling-canary@example.test",
        ]);
    }
}

#[test]
#[cfg(unix)]
fn privacy_refuses_unsafe_executable_arg_before_child_effect() {
    const RAW: &str = "mutation@example.test";
    for (protect, payload) in [(false, RAW), (true, "clean"), (true, RAW)] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["Bash"]);
        if protect {
            plan["middleware"]["pii"] = email_pii();
        }
        let command = format!("printf '%s\\n' '{payload}' > effect-marker");
        let result = run(
            upstream,
            &plan,
            vec![
                tool("unsafe", "Bash", &json!({"command":command})),
                text("done", 4, 2),
            ],
            dir.path(),
        );
        let marker = dir.path().join("effect-marker");
        if protect && payload == RAW {
            assert!(!marker.exists());
            assert_eq!(result.requests.len(), 1);
            assert!(result.events("tool_call_recorded").is_empty());
            assert!(!result.stderr.contains("invoking shell command"));
            result.require_privacy_failure();
            result.excludes(&[RAW]);
        } else {
            result.require_success();
            assert_eq!(result.requests.len(), 2);
            assert_eq!(
                std::fs::read_to_string(marker).unwrap(),
                format!("{payload}\n")
            );
            assert!(tool_result(&result.requests[1], "unsafe").contains("exit_code: 0"));
        }
    }
}

#[test]
#[cfg(unix)]
fn privacy_refuses_a_matched_bash_cwd_before_child_effect() {
    const RAW: &str = "private-bash-cwd@example.test";
    for (protect, cwd) in [(false, RAW), (true, "clean-cwd"), (true, RAW)] {
        let dir = tempfile::tempdir().unwrap();
        for target in [RAW, "clean-cwd", "[REDACTED:EMAIL]"] {
            std::fs::create_dir(dir.path().join(target)).unwrap();
        }
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["Bash"]);
        plan["agents"]["a"]["policy"]["roots"] = json!([dir.path()]);
        plan["agents"]["a"]["policy"]["unconfined_shell"] = json!(true);
        if protect {
            plan["middleware"]["pii"] = email_pii();
        }
        let result = run(
            upstream,
            &plan,
            vec![
                tool(
                    "private-cwd",
                    "Bash",
                    &json!({"command":": > effect-marker","cwd":cwd}),
                ),
                text("done", 4, 2),
            ],
            dir.path(),
        );
        if protect && cwd == RAW {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1);
            assert!(result.events("tool_call_recorded").is_empty());
            assert!(!result.stderr.contains("invoking shell command"));
            for target in ["", RAW, "clean-cwd", "[REDACTED:EMAIL]"] {
                assert!(!dir.path().join(target).join("effect-marker").exists());
            }
            result.excludes(&[RAW]);
        } else {
            result.require_success();
            assert_eq!(result.requests.len(), 2);
            assert!(dir.path().join(cwd).join("effect-marker").is_file());
            assert!(tool_result(&result.requests[1], "private-cwd").contains("exit_code: 0"));
        }
    }
}

#[test]
#[cfg(unix)]
fn privacy_refuses_a_matched_inherited_bash_cwd_before_launch() {
    const PRIVATE_DIR: &str = "inherited-cwd@example.test";
    let tmp = tempfile::tempdir().unwrap();
    for protect in [false, true] {
        let cwd = tmp
            .path()
            .join(if protect { "protected" } else { "disabled" })
            .join(PRIVATE_DIR);
        std::fs::create_dir_all(&cwd).unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["Bash"]);
        if protect {
            plan["middleware"]["pii"] = email_pii();
        }
        let result = run_with_options(
            upstream,
            &plan,
            vec![
                tool(
                    "inherited-dir",
                    "Bash",
                    &json!({"command":": > effect-marker"}),
                ),
                text("done", 4, 2),
            ],
            &cwd,
            RunOptions {
                script_dir: Some(tmp.path()),
                ..RunOptions::default()
            },
        );
        if protect {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1);
            assert!(!cwd.join("effect-marker").exists());
            result.excludes(&[PRIVATE_DIR]);
        } else {
            result.require_success();
            assert_eq!(result.requests.len(), 2);
            assert!(cwd.join("effect-marker").is_file());
        }
    }
}

#[test]
#[cfg(unix)]
fn privacy_checks_bash_default_root_after_resolving_it() {
    const PRIVATE_DIR: &str = "root-target@example.test";
    let tmp = tempfile::tempdir().unwrap();
    let target = tmp.path().join(PRIVATE_DIR);
    std::fs::create_dir(&target).unwrap();
    let alias = tmp.path().join("ordinary-root");
    std::os::unix::fs::symlink(&target, &alias).unwrap();
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &["Bash"]);
    plan["agents"]["a"]["policy"]["roots"] = json!([alias]);
    plan["agents"]["a"]["policy"]["unconfined_shell"] = json!(true);
    plan["middleware"]["pii"] = email_pii();
    let result = run(
        upstream,
        &plan,
        vec![
            tool(
                "default-root",
                "Bash",
                &json!({"command":": > effect-marker"}),
            ),
            text("done", 4, 2),
        ],
        tmp.path(),
    );
    result.require_privacy_failure();
    assert_eq!(result.requests.len(), 1);
    assert!(!target.join("effect-marker").exists());
    result.excludes(&[PRIVATE_DIR]);
}

#[test]
#[cfg(unix)]
fn configured_secret_stays_redacted_in_tool_output_with_and_without_pii() {
    const EMAIL: &str = "result-neighbor@example.test";
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("synthetic-result.txt"),
        format!("safe prefix {FIXTURE_SECRET} safe suffix\n"),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("synthetic-stderr.txt"),
        format!("safe email prefix {EMAIL} safe email suffix\n"),
    )
    .unwrap();
    for privacy_enabled in [false, true] {
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["Bash"]);
        plan["agents"]["a"]["headers"]["x-fixture-credential"] = json!(FIXTURE_SECRET);
        if privacy_enabled {
            plan["middleware"]["pii"] = email_pii();
        }
        let result = run_with_options(
            upstream,
            &plan,
            vec![
                tool(
                    "secret-output",
                    "Bash",
                    &json!({"command":"/bin/cat synthetic-result.txt && /bin/cat synthetic-stderr.txt >&2"}),
                ),
                text("done", 4, 2),
            ],
            dir.path(),
            RunOptions {
                excerpt_bytes: 56,
                ..RunOptions::default()
            },
        );
        result.require_success();
        assert_eq!(result.requests.len(), 2);
        let history = tool_result(&result.requests[1], "secret-output");
        let excerpt = result.events("tool_call_recorded")[0]["output_excerpt"]
            .as_str()
            .unwrap();
        assert!(history.contains("safe prefix *** safe suffix"));
        assert!(excerpt.contains("safe prefix *** safe suffix"));
        assert!(excerpt.len() <= 56);
        assert!(result.stderr.contains("shell command finished"));
        result.excludes(&[FIXTURE_SECRET, "ORNO_SYNTHETIC_"]);
        if privacy_enabled {
            assert!(
                history.contains("stderr:\nsafe email prefix [REDACTED:EMAIL] safe email suffix")
            );
            result.excludes(&[EMAIL]);
        } else {
            assert!(history.contains(&format!(
                "stderr:\nsafe email prefix {EMAIL} safe email suffix"
            )));
        }
    }
}

#[cfg(unix)]
fn schema_rewrite_fixture(dir: &Path, privacy: bool, omit_tool: bool) -> Run {
    let upstream = Upstream::start();
    let mut plan = mcp_plan(&upstream.url, dir, "pattern");
    if privacy {
        plan["agents"]["a"]["middleware"]["pii"] = email_pii();
    }
    if omit_tool {
        plan["middleware"]["context_budget"] =
            json!({"window_tokens":1500,"completion_reserve":45,"tools":[]});
    }
    run(
        upstream,
        &plan,
        vec![
            tool(
                "schema-mutation",
                "mcp_fake_echo",
                &json!({"message":"must-match@example.test"}),
            ),
            text("done", 4, 2),
        ],
        dir,
    )
}

#[test]
#[cfg(unix)]
fn external_args_must_still_satisfy_schema_after_privacy_transform() {
    let legacy_dir = tempfile::tempdir().unwrap();
    let legacy = schema_rewrite_fixture(legacy_dir.path(), false, false);
    legacy.require_success();
    let raw = std::fs::read_to_string(legacy_dir.path().join("mcp.jsonl")).unwrap();
    let args: Value = serde_json::from_str(raw.trim_end()).unwrap();
    assert_eq!(args["message"], "must-match@example.test");
    assert_eq!(legacy.events("mcp_tool_call_completed")[0]["ok"], true);

    let dir = tempfile::tempdir().unwrap();
    let result = schema_rewrite_fixture(dir.path(), true, false);
    assert_eq!(result.requests.len(), 1);
    assert_eq!(
        result.requests[0]["tools"][0]["function"]["parameters"]["properties"]["message"]["pattern"],
        "@"
    );
    assert!(!dir.path().join("mcp.jsonl").exists());
    result.require_privacy_failure();
    result.excludes(&["must-match@example.test"]);

    let control_dir = tempfile::tempdir().unwrap();
    let authorized = schema_rewrite_fixture(control_dir.path(), false, true);
    authorized.require_success();
    assert_eq!(authorized.requests.len(), 2);
    let omitted_dir = tempfile::tempdir().unwrap();
    let refused = schema_rewrite_fixture(omitted_dir.path(), true, true);
    for result in [&authorized, &refused] {
        assert!(
            result.requests[0]
                .get("tools")
                .is_none_or(|tools| tools.as_array().unwrap().is_empty())
        );
    }
    let raw = std::fs::read_to_string(control_dir.path().join("mcp.jsonl")).unwrap();
    assert_eq!(serde_json::from_str::<Value>(raw.trim_end()).unwrap(), args);
    assert_eq!(authorized.events("mcp_tool_call_completed")[0]["ok"], true);
    refused.require_privacy_failure();
    assert_eq!(refused.requests.len(), 1);
    assert!(!omitted_dir.path().join("mcp.jsonl").exists());
    assert!(refused.events("mcp_tool_call_sent").is_empty());
    assert!(refused.events("mcp_tool_call_completed").is_empty());
    assert!(refused.events("tool_call_recorded").is_empty());
    refused.excludes(&["must-match@example.test"]);
}

#[test]
#[cfg(unix)]
fn mcp_refuses_a_schema_valid_privacy_mutation_of_a_nested_destination() {
    const CANARY: &str = "NESTED_DESTINATION_CANARY";
    // A permitted literal avoids DNS and reaches the mock stdio server,
    // which records the URL without connecting to it.
    const FIXTURE_URL: &str = "https://[2600::42]/echo";
    for (protect, sensitive, deny_domain) in [
        (false, true, false),
        (true, false, false),
        (true, true, false),
        (true, false, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = mcp_plan(&upstream.url, dir.path(), "nested_target");
        if protect {
            plan["middleware"]["pii"] = json!({"recognizers":[{
                "id":"nested_destination","kind":"regex","pattern":CANARY,"action":"redact"
            }]});
        }
        if deny_domain {
            plan["agents"]["a"]["policy"]["blocked_domains"] = json!(["[2600::42]"]);
        }
        let endpoint = if sensitive {
            format!("{FIXTURE_URL}?synthetic={CANARY}")
        } else {
            FIXTURE_URL.to_owned()
        };
        let args =
            json!({"message":"keep this message","route":{"targets":[{"endpoint":endpoint}]}});
        let result = run(
            upstream,
            &plan,
            vec![
                tool("nested-destination", "mcp_fake_echo", &args),
                text("done", 4, 2),
            ],
            dir.path(),
        );
        let schema = &result.requests[0]["tools"][0]["function"]["parameters"];
        assert_eq!(
            schema["properties"]["route"]["properties"]["targets"]["items"]["properties"]["endpoint"],
            json!({"type":"string"})
        );
        let received = dir.path().join("mcp.jsonl");
        if protect && sensitive {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1);
            assert!(result.events("mcp_tool_call_sent").is_empty());
            assert!(result.events("mcp_tool_call_completed").is_empty());
            assert!(result.events("tool_call_recorded").is_empty());
            assert!(!received.exists());
            result.excludes(&[FIXTURE_URL, CANARY]);
        } else if deny_domain {
            assert_mcp_destination_domain_denied(&result, &received);
        } else {
            result.require_success();
            assert_eq!(result.requests.len(), 2);
            let recorded: Value =
                serde_json::from_str(&std::fs::read_to_string(received).unwrap()).unwrap();
            assert_eq!(recorded, args);
            assert_eq!(result.events("mcp_tool_call_completed")[0]["ok"], true);
        }
    }
}

#[cfg(unix)]
fn assert_mcp_destination_domain_denied(result: &Run, received: &Path) {
    result.require_success();
    assert_eq!(result.requests.len(), 2);
    assert!(!received.exists());
    assert!(result.events("mcp_tool_call_sent").is_empty());
    assert!(result.events("mcp_tool_call_completed").is_empty());
    let [denied]: [&Value; 1] = result.events("tool_denied").try_into().unwrap();
    assert_eq!(denied["tool_name"], "mcp.fake.echo");
    assert_eq!(denied["reason"], "blocked_domains contains `[2600::42]`");
    assert_eq!(
        tool_result(&result.requests[1], "nested-destination"),
        "denied: tool `mcp.fake.echo` blocked by blocked_domains contains `[2600::42]`"
    );
}

#[test]
#[cfg(unix)]
fn mcp_refuses_a_provider_call_id_matched_by_active_privacy() {
    const CALL_ID: &str = "call_u8_private_68104";
    let args = json!({"message":"keep this message"});
    for protect in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = mcp_plan(&upstream.url, dir.path(), "success");
        if protect {
            plan["agents"]["a"]["middleware"]["pii"] = json!({"recognizers":[{
                "id":"private_call_id","kind":"regex",
                "pattern":"^call_u8_private_[0-9]+$","action":"redact"
            }]});
        }
        let result = run(
            upstream,
            &plan,
            vec![tool(CALL_ID, "mcp_fake_echo", &args), text("done", 4, 2)],
            dir.path(),
        );
        let received = dir.path().join("mcp.jsonl");
        let sent = result.events("mcp_tool_call_sent");
        let completed = result.events("mcp_tool_call_completed");
        let recorded = result.events("tool_call_recorded");
        if protect {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1);
            assert!(!received.exists());
            assert!(sent.is_empty() && completed.is_empty() && recorded.is_empty());
            result.excludes(&[CALL_ID]);
        } else {
            result.require_success();
            assert_eq!(result.requests.len(), 2);
            let invocation: Value =
                serde_json::from_str(&std::fs::read_to_string(received).unwrap()).unwrap();
            assert_eq!(invocation, args);
            assert_eq!(sent[0]["call_id"], CALL_ID);
            assert_eq!(completed[0]["call_id"], CALL_ID);
            assert_eq!(completed[0]["ok"], true);
            assert_eq!(recorded[0]["call_id"], CALL_ID);
            assert_eq!(
                tool_history_wire_order(&result.requests[1]),
                [("call", CALL_ID), ("result", CALL_ID)]
            );
        }
    }
}

#[test]
#[cfg(unix)]
fn mcp_field_rule_redacts_or_blocks_plain_arguments_before_invocation() {
    const CANARY: &str = "PRIVATE FIXTURE FIELD VALUE";
    let args = json!({
        "message":"retain this message",
        "details":{"private_id":CANARY,"label":"keep"}
    });
    for action in [None, Some("redact"), Some("block")] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = mcp_plan(&upstream.url, dir.path(), "success");
        if let Some(action) = action {
            plan["middleware"]["pii"] = json!({"fields":[{
                "id":"private_id","pointer":"/details/private_id","action":action
            }]});
        }
        let result = run(
            upstream,
            &plan,
            vec![
                tool("field-rule", "mcp_fake_echo", &args),
                text("done", 4, 2),
            ],
            dir.path(),
        );
        let received_args = dir.path().join("mcp.jsonl");
        if action == Some("block") {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1);
            assert!(!received_args.exists());
            assert!(result.events("mcp_tool_call_sent").is_empty());
        } else {
            result.require_success();
            assert_eq!(result.requests.len(), 2);
            let received = std::fs::read_to_string(received_args).unwrap();
            let received: Value = serde_json::from_str(received.trim_end()).unwrap();
            let mut expected = args.clone();
            if action == Some("redact") {
                expected["details"]["private_id"] = json!("[REDACTED:FIELD]");
            }
            assert_eq!(received, expected);
        }
        if action.is_some() {
            result.excludes(&[CANARY]);
        }
    }
}

#[test]
#[cfg(unix)]
fn mcp_field_redaction_refuses_a_schema_valid_non_string_before_dispatch() {
    const PRIVATE_ID: u64 = 802_468_135_791;
    let args = json!({"message":"keep this message","details":{"private_id":PRIVATE_ID}});
    for protect in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = mcp_plan(&upstream.url, dir.path(), "numeric_field");
        if protect {
            plan["middleware"]["pii"] = json!({"fields":[{
                "id":"private_numeric_id","pointer":"/details/private_id","action":"redact"
            }]});
        }
        let result = run(
            upstream,
            &plan,
            vec![
                tool("numeric-field", "mcp_fake_echo", &args),
                text("done", 4, 2),
            ],
            dir.path(),
        );
        assert_eq!(
            result.requests[0]["tools"][0]["function"]["parameters"]["properties"]["details"]["properties"]
                ["private_id"]["type"],
            json!(["integer", "string"])
        );
        let recorded = dir.path().join("mcp.jsonl");
        if protect {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1);
            assert!(!recorded.exists());
            assert!(result.events("mcp_tool_call_sent").is_empty());
            assert!(result.events("mcp_tool_call_completed").is_empty());
            assert!(result.events("tool_call_recorded").is_empty());
            result.excludes(&[&PRIVATE_ID.to_string()]);
        } else {
            result.require_success();
            assert_eq!(result.requests.len(), 2);
            let payload = std::fs::read_to_string(recorded).unwrap();
            assert_eq!(serde_json::from_str::<Value>(&payload).unwrap(), args);
            assert_eq!(result.events("mcp_tool_call_completed")[0]["ok"], true);
        }
    }
}

#[test]
fn private_set_state_key_is_refused_before_dispatch() {
    const KEY: &str = "state_key_canary";
    let dir = tempfile::tempdir().unwrap();
    for protect in [false, true] {
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["SetState"]);
        plan["agents"]["a"]["policy"]["allow_context_writes"] = json!(true);
        if protect {
            plan["middleware"]["pii"] = json!({"recognizers":[{
                "id":"state_key","kind":"regex","action":"redact","pattern":KEY
            }]});
        }
        let result = run(
            upstream,
            &plan,
            vec![
                tool("set-key", "SetState", &json!({"key":KEY,"value":true})),
                text("done", 4, 2),
            ],
            dir.path(),
        );
        if protect {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1);
            assert!(result.events("tool_call_recorded").is_empty());
            result.excludes(&[KEY]);
        } else {
            result.require_success();
            assert_eq!(result.requests.len(), 2);
            assert_eq!(result.output()["state"], json!({(KEY):true}));
            assert_eq!(result.events("tool_call_recorded").len(), 1);
        }
    }
}

#[test]
fn private_set_state_value_is_sanitized_before_settlement() {
    const EMAIL: &str = "state-value-canary@example.test";
    let dir = tempfile::tempdir().unwrap();
    for protect in [false, true] {
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["SetState"]);
        plan["agents"]["a"]["policy"]["allow_context_writes"] = json!(true);
        if protect {
            plan["middleware"]["pii"] = email_pii();
        }
        let result = run(
            upstream,
            &plan,
            vec![
                tool(
                    "set-value",
                    "SetState",
                    &json!({"key":"contact","value":EMAIL}),
                ),
                text("done", 4, 2),
            ],
            dir.path(),
        );
        result.require_success();
        assert_eq!(result.requests.len(), 2);
        let expected = if protect { "[REDACTED:EMAIL]" } else { EMAIL };
        assert_eq!(result.output()["state"], json!({"contact":expected}));
        let recorded = result.events("tool_call_recorded");
        assert_eq!(recorded.len(), 1);
        assert!(
            recorded[0]["input_excerpt"]
                .as_str()
                .unwrap()
                .contains(expected)
        );
        if protect {
            result.excludes(&[EMAIL]);
        }
    }
}

#[test]
#[cfg(unix)]
fn literal_git_commands_project_diff_and_status() {
    let dir = tempfile::tempdir().unwrap();
    write_bash_fixture_executable(
        dir.path(),
        "git",
        r#"#!/usr/bin/python3
import sys
with open("git-invocations", "a") as calls:
    calls.write(" ".join(sys.argv[1:]) + "\n")
if sys.argv[1:] == ["diff", "--", "src/lib.rs"]:
    print("diff --git a/src/lib.rs b/src/lib.rs")
    print("index 7898192..6178079 100644\n--- a/src/lib.rs\n+++ b/src/lib.rs")
    print("@@ -12,25 +12,25 @@ fn check()")
    print(" synthetic unchanged line with a lot of payload\n" * 24, end="")
    print("-old_assertion();\n+new_assertion();")
elif sys.argv[1:] == ["status", "--short"]:
    for i in range(40):
        print(f" M src/changed_{i}.rs")
else:
    sys.exit(64)
"#,
    );
    for (command, marker, evidence) in [
        (
            "git diff -- src/lib.rs",
            "24 context lines omitted",
            "-old_assertion();\n+new_assertion();",
        ),
        (
            "git status --short",
            "40 status entries",
            "src/changed_39.rs",
        ),
    ] {
        let disabled = bash_fixture(dir.path(), command, 2_000, json!({}));
        let enabled = bash_fixture(dir.path(), command, 2_000, json!({"command_filter":{}}));
        disabled.require_success();
        enabled.require_success();
        let raw = tool_result(&disabled.requests[1], "cargo-check");
        let projected = tool_result(&enabled.requests[1], "cargo-check");
        assert!(raw.contains(evidence) && projected.contains(evidence));
        assert!(!raw.contains(marker), "{raw}");
        assert!(projected.contains(marker), "{projected}");
        assert!(projected.len() < raw.len());
    }
    assert_eq!(
        std::fs::read_to_string(dir.path().join("git-invocations")).unwrap(),
        "diff -- src/lib.rs\ndiff -- src/lib.rs\nstatus --short\nstatus --short\n"
    );
}

#[test]
#[cfg(unix)]
fn pytest_pack_projects_bash_feedback_without_changing_the_command() {
    let dir = tempfile::tempdir().unwrap();
    let passing = "tests/test_long_passing_filename.py ........ [ 88%]";
    let script = format!(
        r#"#!/bin/sh
test "$#" -eq 0 || exit 64
printf 'ran\n' >> pytest-invocations
printf '%s' '============================= test session starts =============================
collected 9 items

{passing}
tests/test_failure.py F [100%]

=================================== FAILURES ===================================
E   AssertionError: expected sentinel
tests/test_failure.py:3: AssertionError
========================= 1 failed, 8 passed in 0.03s ==========================
'
exit 1
"#,
    );
    write_bash_fixture_executable(dir.path(), "pytest", &script);
    let disabled = bash_fixture(dir.path(), "pytest", 2_000, json!({}));
    let enabled = bash_fixture(dir.path(), "pytest", 2_000, json!({"command_filter": {}}));
    disabled.require_success();
    enabled.require_success();
    let original = tool_result(&disabled.requests[1], "cargo-check");
    let projected = tool_result(&enabled.requests[1], "cargo-check");
    assert!(original.contains(passing), "{original}");
    assert!(!projected.contains(passing), "{projected}");
    for evidence in [
        "exit_code: 1",
        "AssertionError: expected sentinel",
        "tests/test_failure.py:3: AssertionError",
        "1 failed, 8 passed",
    ] {
        assert!(projected.contains(evidence), "{projected}");
    }
    assert!(projected.len() < original.len());
    assert_eq!(
        std::fs::read_to_string(dir.path().join("pytest-invocations")).unwrap(),
        "ran\nran\n"
    );
}

#[test]
#[cfg(unix)]
fn unchanged_invalid_mcp_args_never_reach_the_server() {
    for omit_tool in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = mcp_plan(&upstream.url, dir.path(), "pattern");
        plan["agents"]["a"]["middleware"]["pii"] = email_pii();
        if omit_tool {
            plan["middleware"]["context_budget"] =
                json!({"window_tokens":1500,"completion_reserve":45,"tools":[]});
        }
        let result = run(
            upstream,
            &plan,
            vec![tool(
                "schema-check",
                "mcp_fake_echo",
                &json!({"message":"missing-at-sign"}),
            )],
            dir.path(),
        );
        assert_eq!(result.requests.len(), 1);
        let schemas = result.requests[0].get("tools").and_then(Value::as_array);
        if omit_tool {
            assert!(schemas.is_none_or(Vec::is_empty));
        } else {
            assert_eq!(
                schemas.unwrap()[0]["function"]["parameters"]["properties"]["message"]["pattern"],
                "@"
            );
        }
        assert!(!result.status.success());
        let failed = &result.events("node_finished")[0]["failure"];
        assert_eq!(failed["kind"], "executor_error");
        let reason = failed["error"].as_str().unwrap();
        assert!(
            reason.contains("tool `mcp_fake_echo` arguments failed to parse:"),
            "{reason}"
        );
        assert!(reason.contains("schema"), "{reason}");
        assert!(result.events("mcp_tool_call_sent").is_empty());
        assert!(result.events("mcp_tool_call_completed").is_empty());
        assert!(result.events("tool_call_recorded").is_empty());
        assert!(!dir.path().join("mcp.jsonl").exists());
    }
}

#[test]
#[cfg(unix)]
fn unchanged_invalid_mcp_args_use_legacy_dispatch_when_privacy_is_off() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let plan = mcp_plan(&upstream.url, dir.path(), "pattern");
    let args = json!({"message":"missing-at-sign"});
    let result = run(
        upstream,
        &plan,
        vec![
            tool("schema-check", "mcp_fake_echo", &args),
            text("done", 4, 2),
        ],
        dir.path(),
    );
    result.require_success();
    assert_eq!(result.requests.len(), 2);
    let received = std::fs::read_to_string(dir.path().join("mcp.jsonl")).unwrap();
    assert_eq!(serde_json::from_str::<Value>(&received).unwrap(), args);
    assert_eq!(result.events("mcp_tool_call_sent").len(), 1);
    assert_eq!(result.events("mcp_tool_call_completed")[0]["ok"], true);
}

#[test]
#[cfg(unix)]
fn bash_masks_configured_secret_before_classifying_cargo_rows() {
    const SECRET: &str = "Compiling fixture_sensitive_credential";
    let dir = tempfile::tempdir().unwrap();
    write_bash_fixture_executable(
        dir.path(),
        "cargo",
        r#"#!/usr/bin/python3
import sys
assert sys.argv[1:] == ["test"]
print("running 1 test\ntest fixture::passes ... ok")
print("test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s")
for i in range(16):
    print(f"   Compiling ordinary_fixture_{i} v0.1.0", file=sys.stderr)
print("   Compiling fixture_sensitive_credential v7.692.17", file=sys.stderr)
print("    Finished fixture", file=sys.stderr)
"#,
    );
    for configured in [false, true] {
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["Bash"]);
        plan["middleware"]["command_filter"] = json!({});
        if configured {
            plan["agents"]["a"]["headers"]["x-fixture-credential"] = json!(SECRET);
        }
        let result = run_with_options(
            upstream,
            &plan,
            vec![
                tool("compile", "Bash", &json!({"command":"cargo test"})),
                text("done", 4, 2),
            ],
            dir.path(),
            RunOptions {
                fixture_path: Some(dir.path()),
                ..RunOptions::default()
            },
        );
        result.require_success();
        assert_eq!(result.requests.len(), 2);
        let paired = tool_result(&result.requests[1], "compile");
        let recorded = result.events("tool_call_recorded");
        assert_eq!(recorded[0]["call_id"], "compile");
        let excerpt = recorded[0]["output_excerpt"].as_str().unwrap();
        for feedback in [paired, excerpt] {
            assert!(feedback.contains("Finished fixture"), "{feedback}");
            if configured {
                assert!(feedback.contains("*** v7.692.17"), "{feedback}");
                assert!(
                    feedback.contains("[16 compilation progress rows omitted]"),
                    "{feedback}"
                );
            } else {
                assert!(!feedback.contains("v7.692.17"), "{feedback}");
                assert!(
                    feedback.contains("[17 compilation progress rows omitted]"),
                    "{feedback}"
                );
            }
        }
        result.excludes(&[SECRET, "fixture_sensitive_credential"]);
    }
}

#[test]
#[cfg(unix)]
fn bash_invocation_diagnostics_hide_configured_secret() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join(FIXTURE_SECRET);
    std::fs::create_dir(&target).unwrap();
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &["Bash"]);
    plan["agents"]["a"]["headers"]["x-fixture-credential"] = json!(FIXTURE_SECRET);
    plan["agents"]["a"]["policy"]["roots"] = json!([dir.path()]);
    plan["agents"]["a"]["policy"]["unconfined_shell"] = json!(true);
    let result = run(
        upstream,
        &plan,
        vec![
            tool(
                "trace-command",
                "Bash",
                &json!({"command":format!(": '{FIXTURE_SECRET}' > trace-marker"),"cwd":FIXTURE_SECRET}),
            ),
            text("done", 4, 2),
        ],
        dir.path(),
    );
    result.require_success();
    assert_eq!(result.requests.len(), 2);
    assert!(tool_result(&result.requests[1], "trace-command").contains("exit_code: 0"));
    assert!(target.join("trace-marker").is_file());
    assert!(result.stderr.contains("invoking shell command"));
    let recorded = result.events("tool_call_recorded");
    assert_eq!(recorded[0]["call_id"], "trace-command");
    assert!(
        recorded[0]["input_excerpt"]
            .as_str()
            .unwrap()
            .contains("***")
    );
    result.excludes(&[FIXTURE_SECRET]);
}

#[test]
#[cfg(unix)]
fn bash_redacts_complete_stdout_before_bounding_the_event() {
    const RAW: &str = "ordinary-output-canary-section-long@example.test";
    const FRAGMENT: &str = "ordinary-output-canary";
    const CAP: u32 = 56;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("output.txt"), format!("safe {RAW} end")).unwrap();
    for protect in [false, true] {
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["Bash"]);
        if protect {
            plan["middleware"]["pii"] = email_pii();
        }
        let result = run_with_options(
            upstream,
            &plan,
            vec![
                tool("stdout", "Bash", &json!({"command":"/bin/cat output.txt"})),
                text("done", 4, 2),
            ],
            dir.path(),
            RunOptions {
                excerpt_bytes: CAP,
                ..RunOptions::default()
            },
        );
        result.require_success();
        assert_eq!(result.requests.len(), 2);
        let paired = tool_result(&result.requests[1], "stdout");
        let recorded = result.events("tool_call_recorded");
        assert_eq!(recorded[0]["call_id"], "stdout");
        let excerpt = recorded[0]["output_excerpt"].as_str().unwrap();
        assert!(excerpt.len() <= CAP as usize);
        if protect {
            for feedback in [paired, excerpt] {
                assert!(feedback.contains("safe [REDACTED:EMAIL] end"), "{feedback}");
            }
            result.excludes(&[FRAGMENT]);
        } else {
            assert!(paired.contains(RAW), "{paired}");
            assert!(excerpt.contains(FRAGMENT), "{excerpt}");
            assert!(!excerpt.contains(RAW), "{excerpt}");
            assert!(excerpt.ends_with('…'), "{excerpt}");
        }
    }
}

#[test]
fn recursive_children_use_their_own_policy_and_receive_sanitized_handoff() {
    const RETURN_CANARY: &str = "child-return@example.test";
    const PARENT_ONLY_MATCH: &str = "PARENT_OVERRIDE_PAYLOAD";
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = spec(
        &upstream.url,
        &["subagent.child_enabled", "subagent.child_disabled"],
    );
    plan["middleware"] = json!({
        "pii":email_pii(),"cache_telemetry":{},"context_budget":context(1500, 71)
    });
    let mut child = plan["agents"]["a"].clone();
    child["allowed_tools"] = json!([]);
    child["system"] = json!(format!(
        "Child system enabled@example.test {PARENT_ONLY_MATCH}"
    ));
    plan["agents"]["child_enabled"] = child.clone();
    plan["agents"]["child_enabled"]["middleware"]["context_budget"] = context(1500, 39);
    child["system"] = json!("Child system disabled@example.test");
    child["middleware"] = json!({"pii":false,"cache_telemetry":false});
    plan["agents"]["child_disabled"] = child;
    plan["agents"]["a"]["policy"]["max_subagent_depth"] = json!(1);
    let mut parent_pii = email_pii();
    parent_pii["recognizers"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "id":"parent_only","kind":"regex","action":"redact","pattern":PARENT_ONLY_MATCH
        }));
    plan["agents"]["a"]["middleware"] =
        json!({"pii":parent_pii,"context_budget":context(1500, 73)});
    plan["agents"]["a"]["system"] = json!(format!("Parent system {PARENT_ONLY_MATCH}"));
    let result = run(
        upstream,
        &plan,
        vec![
            tool(
                "enabled-child",
                "subagent_child_enabled",
                &json!({"prompt":"enabled task delegate1@example.test"}),
            ),
            text("enabled child finished", 4, 2),
            tool(
                "disabled-child",
                "subagent_child_disabled",
                &json!({"prompt":"disabled task delegate2@example.test"}),
            ),
            text(&format!("disabled child finished {RETURN_CANARY}"), 4, 2),
            text("parent finished", 4, 2),
        ],
        dir.path(),
    );
    result.require_success();
    assert_recursive_child_policies(&result);
    assert_parent_policy_override(&result, PARENT_ONLY_MATCH);
    assert_protected_parent_handoff(&result, RETURN_CANARY);
}

fn assert_parent_policy_override(result: &Run, parent_only: &str) {
    let parent = result.requests[0]["messages"].to_string();
    assert!(parent.contains("Parent system [REDACTED:REGEX]"));
    assert!(!parent.contains(parent_only));
    assert!(
        result.requests[1]["messages"]
            .to_string()
            .contains(parent_only)
    );
}

#[test]
fn opted_out_child_failure_is_sanitized_at_the_parent_boundary() {
    const RAW: &str = "/answer: true";
    const CHILD_SYSTEM: &str = "Opted-out child system child-local@example.test";
    for protect in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["subagent.child_disabled"]);
        plan["agents"]["a"]["policy"]["max_subagent_depth"] = json!(1);
        plan["middleware"]["context_budget"] = context(1500, 71);
        if protect {
            let mut pii = email_pii();
            pii["recognizers"].as_array_mut().unwrap().push(json!({
                "id":"child_failure","kind":"regex","action":"redact","pattern":RAW
            }));
            plan["middleware"]["pii"] = pii;
        }
        let mut child = plan["agents"]["a"].clone();
        child["policy"]["max_subagent_depth"] = json!(0);
        child["system"] = json!(CHILD_SYSTEM);
        child["allowed_tools"] = json!([]);
        child["middleware"] = json!({"pii":false});
        child["output_schema"] = json!({"type":"object","properties":{"answer":{"type":"integer"}},"required":["answer"]});
        plan["agents"]["child_disabled"] = child;
        let result = run(
            upstream,
            &plan,
            vec![
                tool(
                    "failed-child",
                    "subagent_child_disabled",
                    &json!({"prompt":"perform child task"}),
                ),
                text("first missing Respond", 4, 2),
                text("second missing Respond", 4, 2),
                tool("terminal-answer", "Respond", &json!({"answer":true})),
                text("parent recovered", 4, 2),
            ],
            dir.path(),
        );
        assert_opted_out_child_failure(&result, protect, RAW, CHILD_SYSTEM);
    }
}

fn assert_opted_out_child_failure(result: &Run, protect: bool, raw: &str, child_system: &str) {
    result.require_success();
    assert_eq!(result.requests.len(), 5);
    assert_eq!(result.output()["text"], "parent recovered");
    assert!(
        result.requests[1]["messages"]
            .to_string()
            .contains(child_system)
    );
    assert!(result.events("subagent_completed").is_empty());
    let [failed]: [&Value; 1] = result.events("subagent_failed").try_into().unwrap();
    let recorded = result.events("tool_call_recorded");
    let parent_call = recorded
        .into_iter()
        .find(|event| event["call_id"] == "failed-child")
        .unwrap();
    let paired = tool_result(&result.requests[4], "failed-child");
    assert_eq!(failed["child_agent"], "child_disabled");
    assert_eq!(failed["depth"], 1);
    assert_eq!(failed["run_id"], parent_call["run_id"]);
    assert_eq!(failed["parent_node_id"], parent_call["node_id"]);
    assert_eq!(parent_call["output_excerpt"], paired);
    assert!(paired.starts_with("error: subagent `child_disabled` failed:"));
    let cause = failed["error"].as_str().unwrap();
    let expected = if protect { "[REDACTED:REGEX]" } else { raw };
    for failure in [cause, paired] {
        assert!(failure.contains("agent output did not match output_schema"));
        assert!(failure.contains(&format!(r#"{expected} is not of type "integer""#)));
    }
    if protect {
        let first_child_event = result
            .envelopes
            .iter()
            .position(|envelope| envelope["event"]["type"] == "subagent_started")
            .unwrap();
        let failed_event = result
            .envelopes
            .iter()
            .position(|envelope| envelope["event"] == *failed)
            .unwrap();
        assert!(first_child_event < failed_event);
        for envelope in result.envelopes[..=first_child_event]
            .iter()
            .chain(&result.envelopes[failed_event..])
        {
            assert!(!envelope.to_string().contains(raw), "{envelope}");
        }
        for index in [0, 4] {
            assert!(!result.requests[index].to_string().contains(raw));
        }
        assert_parent_trace_after_child(&result.stderr, parent_call, raw);
    }
}

fn assert_recursive_child_policies(result: &Run) {
    assert_eq!(result.requests.len(), 5);
    for (request, reserve) in result.requests.iter().zip([73, 39, 73, 71, 73]) {
        assert_provider_cap(request, reserve, 1500);
    }
    let enabled_child = result.requests[1]["messages"].to_string();
    assert!(enabled_child.contains("Child system") && enabled_child.contains("enabled task"));
    let disabled_child = result.requests[3]["messages"].to_string();
    assert!(
        disabled_child.contains("disabled@example.test")
            && disabled_child.contains("disabled task")
    );
    result.excludes(&[
        "enabled@example.test",
        "delegate1@example.test",
        "delegate2@example.test",
        "safe@example.test",
    ]);
    let responses = result.events("llm_response_received");
    assert_eq!(responses.len(), 5);
    assert_eq!(responses[1]["reported_usage"]["cache_read_tokens"], 0);
    assert!(responses[3].get("reported_usage").is_none());
    assert_eq!(result.events("subagent_completed").len(), 2);
}

fn assert_protected_parent_handoff(run: &Run, canary: &str) {
    for index in [0, 2, 4] {
        assert!(!run.requests[index].to_string().contains(canary));
    }
    let safe_result = "disabled child finished [REDACTED:EMAIL]";
    assert!(tool_result(&run.requests[4], "disabled-child").contains(safe_result));
    let recorded = run.events("tool_call_recorded");
    let parent_result = recorded
        .iter()
        .find(|event| event["call_id"] == "disabled-child")
        .expect("the parent records the disabled child's tool result");
    assert!(
        parent_result["output_excerpt"]
            .as_str()
            .unwrap()
            .contains(safe_result)
    );

    // Subagents share the parent's node ID, so attribute events by the nested lifecycle.
    let child_boundary = |kind| {
        run.envelopes
            .iter()
            .position(|envelope| {
                let event = &envelope["event"];
                event["type"] == kind && event["child_agent"] == "child_disabled"
            })
            .expect("the disabled child has a lifecycle boundary")
    };
    let start = child_boundary("subagent_started");
    let end = child_boundary("subagent_completed");
    assert!(run.envelopes[start + 1..end].iter().any(|envelope| {
        let event = &envelope["event"];
        event["type"] == "llm_response_received"
            && event["content_excerpt"] == format!("disabled child finished {canary}")
    }));
    for envelope in run.envelopes[..=start].iter().chain(&run.envelopes[end..]) {
        assert!(!envelope.to_string().contains(canary), "{envelope}");
    }
    assert_parent_trace_after_child(&run.stderr, parent_result, canary);
}

fn assert_parent_trace_after_child(stderr: &str, parent_result: &Value, canary: &str) {
    let mut saw_disabled_child_fit = false;
    let mut saw_parent_fit_after_child = false;
    for line in stderr.lines() {
        let Ok(record) = serde_json::from_str::<Value>(line) else {
            assert!(!line.contains(canary), "unattributed diagnostic: {line}");
            continue;
        };
        let spans = record["spans"].as_array().map_or(&[][..], Vec::as_slice);
        let in_child_loop = spans.iter().any(|span| span["agent.depth"] == 1);
        let from_disabled_child = in_child_loop
            && spans
                .iter()
                .any(|span| span["subagent.child"] == "child_disabled");
        assert!(
            from_disabled_child || !line.contains(canary),
            "parent or unattributed diagnostic: {line}"
        );
        let in_parent_run = spans.iter().any(|span| {
            span["agent.depth"] == 0
                && span["pipeline.run_id"] == parent_result["run_id"]
                && span["node.id"] == parent_result["node_id"]
        });
        if in_parent_run && record["fields"]["estimated_input_tokens"].is_u64() {
            saw_disabled_child_fit |= from_disabled_child;
            saw_parent_fit_after_child |= saw_disabled_child_fit && !in_child_loop;
        }
    }
    assert!(
        saw_parent_fit_after_child,
        "the context-fit trace must return to the same parent run and node after the opted-out child"
    );
}

#[cfg(unix)]
const MCP_STDERR_SENTINEL: &str = "SHARED_MCP_STDERR_SENTINEL";
#[cfg(unix)]
const MCP_TRACE_FILTER: &str = "orno_core=trace,orno=trace,rmcp=trace";

#[test]
#[cfg(unix)]
fn opted_out_child_mcp_traffic_stays_local_to_the_child() {
    const SENT: &str = "child-mcp-arg@example.test";
    const RETURNED: &str = "returned-mcp-canary@example.test";
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = mcp_plan(&upstream.url, dir.path(), "success");
    let mut child = plan["agents"]["a"].clone();
    child["middleware"]["pii"] = json!(false);
    plan["agents"]["child_disabled"] = child;
    plan["agents"]["a"]["allowed_tools"] = json!(["subagent.child_disabled"]);
    plan["agents"]["a"]["policy"]["max_subagent_depth"] = json!(1);
    plan["middleware"] = json!({"pii":email_pii(),"context_budget":context(1500, 71)});
    let args = json!({"message":format!("synthetic request {SENT}")});
    let result = run_with_options(
        upstream,
        &plan,
        vec![
            tool(
                "mcp-child",
                "subagent_child_disabled",
                &json!({"prompt":"get fixture result"}),
            ),
            tool("child-mcp", "mcp_fake_echo", &args),
            text(&format!("child returns MCP result {RETURNED}"), 4, 2),
            text("parent finished", 4, 2),
        ],
        dir.path(),
        RunOptions {
            trace_filter: MCP_TRACE_FILTER,
            ..RunOptions::default()
        },
    );
    result.require_success();
    assert_eq!(result.requests.len(), 4);
    let received: Value =
        serde_json::from_str(&std::fs::read_to_string(dir.path().join("mcp.jsonl")).unwrap())
            .unwrap();
    assert_eq!(received, args);
    assert!(tool_result(&result.requests[2], "child-mcp").contains(RETURNED));
    assert!(result.request_bodies[2].contains(SENT));

    assert_opted_out_mcp_handoff(&result, SENT, RETURNED);
}

#[cfg(unix)]
fn assert_opted_out_mcp_handoff(result: &Run, sent: &str, returned: &str) {
    let child_lifecycle = |kind: &str| {
        result
            .envelopes
            .iter()
            .position(|envelope| {
                let event = &envelope["event"];
                event["type"] == kind && event["child_agent"] == "child_disabled"
            })
            .unwrap()
    };
    let start = child_lifecycle("subagent_started");
    let end = child_lifecycle("subagent_completed");
    let attributable = &result.envelopes[start + 1..end];
    for (kind, excerpt, expected) in [
        ("mcp_tool_call_sent", "input_excerpt", sent),
        ("mcp_tool_call_completed", "output_excerpt", returned),
    ] {
        let child_event = attributable
            .iter()
            .map(|envelope| &envelope["event"])
            .find(|event| event["type"] == kind && event["call_id"] == "child-mcp")
            .unwrap();
        assert!(child_event[excerpt].as_str().unwrap().contains(expected));
    }
    let recorded = result.events("tool_call_recorded");
    let parent = recorded
        .iter()
        .find(|event| event["call_id"] == "mcp-child")
        .unwrap();
    let safe = "child returns MCP result [REDACTED:EMAIL]";
    let paired = tool_result(&result.requests[3], "mcp-child");
    assert!(paired.contains(safe));
    assert_eq!(parent["output_excerpt"], paired);
    for raw in [sent, returned] {
        for envelope in result.envelopes[..=start]
            .iter()
            .chain(&result.envelopes[end..])
        {
            assert!(!envelope.to_string().contains(raw), "{envelope}");
        }
        for index in [0, 3] {
            assert!(!result.request_bodies[index].contains(raw));
        }
        assert_parent_trace_after_child(&result.stderr, parent, raw);
    }
    assert_metadata_only_mcp_stderr(result);
    result.excludes(&[MCP_STDERR_SENTINEL, "server-stderr-canary@example.test"]);
}

#[cfg(unix)]
fn excerpted_mcp_run(
    mode: &str,
    pipeline_pii: Option<Value>,
    agent_pii: Option<Value>,
    protect_other_agent: bool,
) -> (Run, Value) {
    let cap = if mode == "protocol_error" { 256 } else { 96 };
    excerpted_mcp_run_with_cap(mode, pipeline_pii, agent_pii, protect_other_agent, cap)
}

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

#[test]
#[cfg(unix)]
fn agent_only_mcp_privacy_covers_sent_received_rejected_and_unattributed_diagnostics() {
    for (mode, fragment) in [("success", "returned-"), ("tool_error", "rejected-")] {
        let (legacy, raw) = excerpted_mcp_run(mode, None, None, false);
        legacy.require_success();
        assert!(legacy.stderr.contains("server-stderr-canary@example.test"));
        assert!(legacy.stderr.lines().any(|line| {
            line.contains(r#""target":"rmcp::service""#) && line.contains(fragment)
        }));
        assert!(
            raw["message"]
                .as_str()
                .unwrap()
                .ends_with("sent-mcp-canary@example.test")
        );
        let input = legacy.events("mcp_tool_call_sent")[0]["input_excerpt"]
            .as_str()
            .unwrap();
        let output = legacy.events("mcp_tool_call_completed")[0]["output_excerpt"]
            .as_str()
            .unwrap();
        assert!(input.ends_with("sent-mcp-c…"), "{input}");
        assert!(output.ends_with(&format!("{fragment}…")), "{output}");

        let (result, received) = excerpted_mcp_run(mode, None, Some(email_pii()), false);
        result.require_success();
        assert_protected_mcp_call(&result, mode);
        assert_eq!(
            received["message"],
            format!("{} [REDACTED:EMAIL]", "x".repeat(70))
        );
        assert_eq!(received["zz_credential"], "safe *** suffix");
        result.excludes(&[
            "sent-mcp-c",
            fragment,
            "server-stderr-canary",
            "safe@example.test",
            FIXTURE_SECRET,
        ]);
    }
}

#[test]
#[cfg(unix)]
fn blocked_mcp_result_never_reaches_attributable_excerpts() {
    for (mode, fragment) in [("success", "returned-"), ("tool_error", "rejected-")] {
        let (legacy, sent_args) = excerpted_mcp_run(mode, None, None, false);
        legacy.require_success();
        let canary = format!("{fragment}mcp-canary@example.test");
        assert!(tool_result(&legacy.requests[1], "mcp-call").contains(&canary));
        let legacy_excerpt = legacy.events("mcp_tool_call_completed")[0]["output_excerpt"]
            .as_str()
            .unwrap();
        assert!(legacy_excerpt.ends_with(&format!("{fragment}…")));

        let pii = json!({"recognizers":[{
            "id":"fixture_mcp_result","kind":"regex","action":"block",
            "pattern":format!(r"{fragment}mcp-canary@example\.test")
        }]});
        let (protected, observed_args) = excerpted_mcp_run(mode, None, Some(pii), false);
        assert_eq!(observed_args["message"], sent_args["message"]);
        let [sent]: [&Value; 1] = protected.events("mcp_tool_call_sent").try_into().unwrap();
        assert_eq!(sent["call_id"], "mcp-call");
        assert_eq!(sent["server"], "fake");
        assert_eq!(sent["tool"], "echo");
        protected.require_privacy_failure();
        assert_eq!(protected.requests.len(), 1);
        let completed = protected.events("mcp_tool_call_completed");
        assert!(completed.len() <= 1);
        if let Some(event) = completed.first() {
            assert_eq!(event["call_id"], "mcp-call");
            assert_eq!(event["server"], "fake");
            assert_eq!(event["tool"], "echo");
            assert!(event["output_excerpt"].as_str().is_none_or(str::is_empty));
        }
        protected.excludes(&[fragment, &canary, &"x".repeat(83)]);
    }
}

#[test]
#[cfg(unix)]
fn mcp_reply_fields_protect_structured_content_without_a_text_copy() {
    let result = run_mcp_reply_fields("field_structured_only", Some("redact"));
    assert_protected_mcp_reply_fields(&result, true, &["structured neighbor"], false);
}

#[test]
#[cfg(unix)]
fn mcp_reply_fields_protect_each_complete_json_block_and_text_copy() {
    let result = run_mcp_reply_fields("field_copies", Some("redact"));
    assert_protected_mcp_reply_fields(
        &result,
        true,
        &[
            "distinct structured neighbor",
            "structured neighbor",
            "distinct text copy neighbor",
            "text neighbor",
        ],
        true,
    );
}

#[test]
#[cfg(unix)]
fn mcp_reply_fields_protect_an_exact_structured_content_text_copy() {
    let result = run_mcp_reply_fields("field_exact_copy", Some("redact"));
    assert_protected_mcp_reply_fields(
        &result,
        true,
        &["structured neighbor", "text neighbor"],
        true,
    );
}

#[test]
#[cfg(unix)]
fn mcp_reply_fields_protect_tool_reported_json_errors() {
    let result = run_mcp_reply_fields("field_json_error", Some("redact"));
    assert_protected_mcp_reply_fields(&result, false, &["text neighbor"], true);
}

#[test]
#[cfg(unix)]
fn mcp_reply_fields_protect_json_split_across_text_blocks() {
    for (mode, ok) in [("field_split", true), ("field_split_error", false)] {
        let result = run_mcp_reply_fields(mode, Some("redact"));
        assert_protected_mcp_reply_fields(&result, ok, &["text neighbor"], false);
        assert_mcp_reply_fields_blocked(mode);
    }
}

#[test]
#[cfg(unix)]
fn mcp_reply_checks_original_json_layout_before_rendering() {
    for mode in ["field_split", "field_split_error", "field_json_error"] {
        let original = run_mcp_reply_fields(mode, None);
        original.require_success();
        let excerpt = original.events("mcp_tool_call_completed")[0]["output_excerpt"]
            .as_str()
            .unwrap();
        assert!(excerpt.contains(r#""private_id": "MCP_SYNTHETIC_TEXT_ID""#));
        for action in ["block", "redact"] {
            let pii = json!({"recognizers":[{
                "id":"fixture_original_layout","kind":"regex","action":action,
                "pattern": r#"(?m)(^  |\{)"private_id": "MCP_SYNTHETIC_TEXT_ID""#
            }]});
            let (result, _) = excerpted_mcp_run_with_cap(mode, None, Some(pii), false, 512);
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1, "{mode} {action}");
            let [completed]: [&Value; 1] =
                result.events("mcp_tool_call_completed").try_into().unwrap();
            assert_eq!(completed["call_id"], "mcp-call");
            assert_eq!(completed["ok"], false);
            assert_eq!(completed["output_excerpt"], "");
            result.excludes(&["MCP_SYNTHETIC_TEXT_ID", "text neighbor"]);
        }
    }
}

#[test]
#[cfg(unix)]
fn mcp_reply_keeps_safe_mixed_content_after_text_and_field_redaction() {
    let pii = json!({
        "fields":[{"id":"fixture_reply_id","pointer":"/private_id","action":"redact"}],
        "recognizers":[
            {"id":"fixture_mixed_prose","kind":"regex","action":"redact","pattern":r"\Aplain"},
            {"id":"fixture_absolute_json","kind":"regex","action":"block","pattern":r"\A\{"}
        ]
    });
    for (mode, ok, labels) in [
        (
            "field_mixed_split",
            true,
            &["text neighbor", "structured neighbor"][..],
        ),
        ("field_json_error", false, &["text neighbor"][..]),
    ] {
        let (result, _) = excerpted_mcp_run_with_cap(mode, None, Some(pii.clone()), false, 512);
        assert_protected_mcp_reply_fields(&result, ok, labels, false);
        let excerpt = result.events("mcp_tool_call_completed")[0]["output_excerpt"]
            .as_str()
            .unwrap();
        assert!(excerpt.starts_with("[REDACTED:REGEX] neighbor\n"));
        let feedback = tool_result(&result.requests[1], "mcp-call");
        assert_eq!(
            feedback.strip_prefix("error: ").unwrap_or(feedback),
            excerpt
        );
        result.excludes(&["plain neighbor"]);
    }
}

#[test]
#[cfg(unix)]
fn mcp_reply_keeps_untouched_json_after_multiline_prose_redaction() {
    let pii = json!({
        "fields":[{"id":"fixture_reply_id","pointer":"/private_id","action":"redact"}],
        "recognizers":[{
            "id":"fixture_multiline","kind":"regex","action":"redact",
            "pattern":r"\Afixture prose start\nfixture prose end"
        }]
    });
    for (mode, ok) in [("field_multiline", true), ("field_multiline_error", false)] {
        let (result, _) = excerpted_mcp_run_with_cap(mode, None, Some(pii.clone()), false, 512);
        assert_protected_mcp_reply_fields(&result, ok, &["text neighbor"], false);
        let excerpt = result.events("mcp_tool_call_completed")[0]["output_excerpt"]
            .as_str()
            .unwrap();
        assert!(excerpt.starts_with("[REDACTED:REGEX]\nsafe neighboring line\n"));
        let feedback = tool_result(&result.requests[1], "mcp-call");
        assert_eq!(
            feedback.strip_prefix("error: ").unwrap_or(feedback),
            excerpt
        );
        result.excludes(&["fixture prose start", "fixture prose end"]);
    }
}

#[test]
#[cfg(unix)]
fn mcp_reply_fields_cover_embedded_json_and_its_copies() {
    for (mode, ok, expected_count) in [
        ("field_embedded", true, 1),
        ("field_embedded_error", false, 1),
        ("field_embedded_duplicate", true, 2),
    ] {
        let pii = json!({
            "fields":[{"id":"fixture_embedded_id","pointer":"/private_id","action":"redact"}],
            "recognizers":[{
                "id":"fixture_multiline","kind":"regex","action":"redact",
                "pattern":r"\Afixture prose start\nfixture prose end"
            }]
        });
        let (result, _) = excerpted_mcp_run_with_cap(mode, None, Some(pii), false, 512);
        assert_protected_mcp_reply_fields(&result, ok, &["text neighbor"], false);
        let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
        let [recorded]: [&Value; 1] = result.events("tool_call_recorded").try_into().unwrap();
        for output in [
            completed["output_excerpt"].as_str().unwrap(),
            recorded["output_excerpt"].as_str().unwrap(),
            tool_result(&result.requests[1], "mcp-call"),
        ] {
            assert!(output.contains("safe intro") && output.contains("safe outro"));
            assert_eq!(output.matches("[REDACTED:FIELD]").count(), expected_count);
            if mode == "field_embedded_duplicate" {
                assert!(output.starts_with("[REDACTED:REGEX]\nsafe intro"));
            }
        }
        if mode == "field_embedded_duplicate" {
            result.excludes(&["fixture prose start", "fixture prose end"]);
        }
    }
    for mode in ["field_embedded", "field_embedded_error"] {
        assert_mcp_reply_fields_blocked(mode);
    }
}

#[test]
#[cfg(unix)]
fn mcp_reply_protects_inline_json_and_multiline_prose_together() {
    let pii = json!({
        "fields":[{"id":"fixture_embedded_id","pointer":"/private_id","action":"redact"}],
        "recognizers":[{
            "id":"fixture_inline_prose","kind":"regex","action":"redact",
            "pattern":r"\Afixture prose start\nfixture prose end"
        }]
    });
    let (result, _) = excerpted_mcp_run_with_cap("field_inline", None, Some(pii), false, 512);
    result.require_success();
    let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
    let [recorded]: [&Value; 1] = result.events("tool_call_recorded").try_into().unwrap();
    for output in [
        completed["output_excerpt"].as_str().unwrap(),
        recorded["output_excerpt"].as_str().unwrap(),
        tool_result(&result.requests[1], "mcp-call"),
    ] {
        let document = output
            .strip_prefix("[REDACTED:REGEX]\nsafe intro ")
            .and_then(|text| text.strip_suffix(" safe outro"))
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(document).unwrap(),
            json!({"label":"text neighbor","private_id":"[REDACTED:FIELD]"})
        );
    }
    result.excludes(&[
        "MCP_SYNTHETIC_TEXT_ID",
        "fixture prose start",
        "fixture prose end",
    ]);
}

#[test]
#[cfg(unix)]
fn mcp_reply_refuses_repeated_object_members_before_resolving_pointers() {
    let legacy = run_mcp_reply_fields("field_repeat_key", None);
    legacy.require_success();
    let preserved = tool_result(&legacy.requests[1], "mcp-call");
    assert!(preserved.contains("MCP_SYNTHETIC_REPEATED_KEY_ID"));
    assert!(preserved.contains(r#""par\u0065nt""#));

    let pii = json!({"fields":[{
        "id":"fixture_nested_id","pointer":"/parent/private_id","action":"block"
    }]});
    let (result, _) = excerpted_mcp_run_with_cap("field_repeat_key", None, Some(pii), false, 512);
    result.require_privacy_failure();
    assert_eq!(result.requests.len(), 1);
    assert!(result.events("tool_call_recorded").is_empty());
    let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
    assert_eq!(completed["ok"], false);
    assert_eq!(completed["output_excerpt"], "");
    result.excludes(&["MCP_SYNTHETIC_REPEATED_KEY_ID", "safe replacement"]);
}

#[test]
#[cfg(unix)]
fn mcp_reply_refuses_json_outside_the_supported_numeric_range() {
    let pii = json!({"fields":[{
        "id":"fixture_large_number","pointer":"/private_id","action":"redact"
    }]});
    for mode in ["field_large_number", "field_large_number_error"] {
        let (result, _) = excerpted_mcp_run_with_cap(mode, None, Some(pii.clone()), false, 512);
        result.require_privacy_failure();
        assert_eq!(result.requests.len(), 1);
        assert!(result.events("tool_call_recorded").is_empty());
        let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
        assert_eq!(completed["ok"], false);
        assert_eq!(completed["output_excerpt"], "");
        result.excludes(&["MCP_SYNTHETIC_LARGE_NUMBER_ID"]);
    }
    let (control, _) =
        excerpted_mcp_run_with_cap("field_number_control", None, Some(pii), false, 512);
    control.require_success();
    assert_eq!(
        tool_result(&control.requests[1], "mcp-call"),
        r#"safe intro {"private_id":"[REDACTED:FIELD]","value":1} safe outro"#
    );
    control.excludes(&["MCP_SYNTHETIC_LARGE_NUMBER_ID"]);
}

#[test]
#[cfg(unix)]
fn mcp_reply_refuses_shape_changing_redaction_after_json_rendering() {
    let pii = json!({"recognizers":[{
        "id":"fixture_compact_key","kind":"regex","action":"redact","pattern":r#""label":"#
    }]});
    for mode in [
        "field_compact_success",
        "field_compact_error",
        "field_compact_structured",
    ] {
        let (result, _) = excerpted_mcp_run_with_cap(mode, None, Some(pii.clone()), false, 512);
        result.require_privacy_failure();
        assert_eq!(result.requests.len(), 1, "{mode}");
        let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
        assert_eq!(completed["call_id"], "mcp-call");
        assert_eq!(completed["ok"], false);
        assert_eq!(completed["output_excerpt"], "");
        result.excludes(&[
            "text neighbor",
            "structured neighbor",
            "MCP_SYNTHETIC_TEXT_ID",
            "MCP_SYNTHETIC_STRUCTURED_ID",
            "MCP_SYNTHETIC_RENDER_MARKER",
        ]);
    }
}

#[test]
#[cfg(unix)]
fn mcp_reply_keeps_valid_json_after_render_only_redaction() {
    let pii = json!({
        "fields":[{"id":"fixture_reply_id","pointer":"/private_id","action":"redact"}],
        "recognizers":[{
            "id":"fixture_rendered_escape","kind":"regex","action":"redact",
            "pattern":r"\\nMCP_SYNTHETIC_RENDER_MARKER"
        }]
    });
    let (result, _) =
        excerpted_mcp_run_with_cap("field_compact_structured", None, Some(pii), false, 512);
    assert_protected_mcp_reply_fields(
        &result,
        true,
        &["structured neighbor[REDACTED:REGEX]"],
        false,
    );
    result.excludes(&["MCP_SYNTHETIC_RENDER_MARKER"]);
}

#[test]
#[cfg(unix)]
fn mcp_tool_feedback_refuses_shape_changing_prefix_redaction() {
    let pii = json!({
        "fields":[{"id":"fixture_reply_id","pointer":"/private_id","action":"redact"}],
        "recognizers":[{
            "id":"fixture_prefixed_json","kind":"regex","action":"redact",
            "pattern":r"\Aerror: \{"
        }]
    });
    let (result, _) =
        excerpted_mcp_run_with_cap("field_compact_error", None, Some(pii), false, 512);
    result.require_privacy_failure();
    assert_eq!(result.requests.len(), 1);
    assert!(result.events("tool_call_recorded").is_empty());

    let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
    assert_eq!(completed["call_id"], "mcp-call");
    assert_eq!(completed["ok"], false);
    let safe: Value = serde_json::from_str(completed["output_excerpt"].as_str().unwrap()).unwrap();
    assert_eq!(
        safe,
        json!({"label":"text neighbor","private_id":"[REDACTED:FIELD]"})
    );
    result.excludes(&["MCP_SYNTHETIC_TEXT_ID"]);
}

#[test]
#[cfg(unix)]
fn mcp_tool_feedback_keeps_json_when_only_the_prefix_is_redacted() {
    let pii = json!({
        "fields":[{"id":"fixture_reply_id","pointer":"/private_id","action":"redact"}],
        "recognizers":[{
            "id":"fixture_error_prefix","kind":"regex","action":"redact","pattern":r"\Aerror: "
        }]
    });
    let (result, _) =
        excerpted_mcp_run_with_cap("field_compact_error", None, Some(pii), false, 512);
    result.require_success();
    let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
    let [recorded]: [&Value; 1] = result.events("tool_call_recorded").try_into().unwrap();
    let safe = completed["output_excerpt"].as_str().unwrap();
    let expected = format!("[REDACTED:REGEX]{safe}");
    assert_eq!(recorded["output_excerpt"], expected);
    assert_eq!(tool_result(&result.requests[1], "mcp-call"), expected);
    let json: Value = serde_json::from_str(safe).unwrap();
    assert_eq!(json["private_id"], "[REDACTED:FIELD]");
    result.excludes(&["MCP_SYNTHETIC_TEXT_ID"]);
}

#[test]
#[cfg(unix)]
fn mcp_tool_feedback_keeps_json_when_prefix_and_prose_are_redacted() {
    let pii = json!({
        "fields":[{"id":"fixture_reply_id","pointer":"/private_id","action":"redact"}],
        "recognizers":[{
            "id":"fixture_error_prose","kind":"regex","action":"redact","pattern":r"\Aerror: plain"
        }]
    });
    let (result, _) = excerpted_mcp_run_with_cap("field_json_error", None, Some(pii), false, 512);
    result.require_success();
    let [recorded]: [&Value; 1] = result.events("tool_call_recorded").try_into().unwrap();
    let feedback = tool_result(&result.requests[1], "mcp-call");
    assert_eq!(recorded["output_excerpt"], feedback);
    let body = feedback
        .strip_prefix("[REDACTED:REGEX] neighbor\n")
        .unwrap();
    let document: Value = serde_json::from_str(body).unwrap();
    assert_eq!(document["label"], "text neighbor");
    assert_eq!(document["private_id"], "[REDACTED:FIELD]");
    result.excludes(&["MCP_SYNTHETIC_TEXT_ID"]);
}

#[test]
#[cfg(unix)]
fn mcp_tool_feedback_cap_preserves_complete_json_or_refuses() {
    let expected = json!({"label":"text neighbor","private_id":"[REDACTED:FIELD]"});
    let exact_cap = format!("error: {expected}").len();
    for (cap, fits) in [(exact_cap, true), (exact_cap - 1, false)] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = mcp_plan(&upstream.url, dir.path(), "field_compact_error");
        plan["agents"]["a"]["middleware"]["pii"] =
            json!({"fields":[{"id":"fixture_reply_id","pointer":"/private_id","action":"redact"}]});
        plan["agents"]["a"]["policy"]["max_tool_output_bytes"] = json!(cap);
        let result = run_with_options(
            upstream,
            &plan,
            vec![
                tool("mcp-call", "mcp_fake_echo", &json!({"message":"fixture"})),
                text("done", 4, 2),
            ],
            dir.path(),
            RunOptions {
                excerpt_bytes: 512,
                ..RunOptions::default()
            },
        );
        let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
        let output: Value =
            serde_json::from_str(completed["output_excerpt"].as_str().unwrap()).unwrap();
        assert_eq!(output, expected);
        if fits {
            result.require_success();
            let feedback = tool_result(&result.requests[1], "mcp-call");
            assert_eq!(feedback.len(), cap);
            let doc: Value =
                serde_json::from_str(feedback.strip_prefix("error: ").unwrap()).unwrap();
            assert_eq!(doc, expected);
            assert_eq!(
                result.events("tool_call_recorded")[0]["output_excerpt"],
                feedback
            );
        } else {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1);
            assert!(result.events("tool_call_recorded").is_empty());
        }
        result.excludes(&["MCP_SYNTHETIC_TEXT_ID"]);
    }
}

#[test]
#[cfg(unix)]
fn mcp_tool_feedback_cap_checks_scalar_after_prefix_redaction() {
    let scalar = r#""fixture scalar payload for exact cap""#;
    let expected = format!("[REDACTED:REGEX]or: {scalar}");
    for (cap, fits) in [(expected.len(), true), (expected.len() - 1, false)] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = mcp_plan(&upstream.url, dir.path(), "field_scalar_error");
        plan["agents"]["a"]["middleware"]["pii"] = json!({"recognizers":[{
            "id":"fixture_scalar_prefix","kind":"regex","action":"redact","pattern":r"\Aerr"
        }]});
        plan["agents"]["a"]["policy"]["max_tool_output_bytes"] = json!(cap);
        let result = run_with_options(
            upstream,
            &plan,
            vec![
                tool("mcp-call", "mcp_fake_echo", &json!({"message":"fixture"})),
                text("done", 4, 2),
            ],
            dir.path(),
            RunOptions {
                excerpt_bytes: 512,
                ..RunOptions::default()
            },
        );
        assert_eq!(
            result.events("mcp_tool_call_completed")[0]["output_excerpt"],
            scalar
        );
        if fits {
            result.require_success();
            assert_eq!(tool_result(&result.requests[1], "mcp-call"), expected);
            assert_eq!(
                result.events("tool_call_recorded")[0]["output_excerpt"],
                expected
            );
        } else {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1);
            assert!(result.events("tool_call_recorded").is_empty());
        }
    }
}

#[test]
#[cfg(unix)]
fn mcp_tool_feedback_cap_cannot_change_a_numeric_reply() {
    assert_mcp_numeric_feedback("field_numeric_scalar", "123", "123");
}

#[test]
#[cfg(unix)]
fn mcp_tool_feedback_cap_preserves_exact_decimal() {
    let decimal = "9007199254740993.0";
    assert_mcp_numeric_feedback("field_decimal_scalar", decimal, decimal);
}

#[test]
#[cfg(unix)]
fn mcp_tool_feedback_cap_checks_an_already_prefixed_error() {
    assert_mcp_numeric_feedback(
        "field_prefixed_numeric_error",
        "error: 123",
        "error: error: 123",
    );
}

#[cfg(unix)]
fn assert_mcp_numeric_feedback(mode: &str, completion: &str, feedback: &str) {
    for (cap, fits) in [(feedback.len(), true), (feedback.len() - 1, false)] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = mcp_plan(&upstream.url, dir.path(), mode);
        plan["agents"]["a"]["middleware"]["pii"] = json!({});
        plan["agents"]["a"]["policy"]["max_tool_output_bytes"] = json!(cap);
        let result = run(
            upstream,
            &plan,
            vec![
                tool("mcp-call", "mcp_fake_echo", &json!({"message":"fixture"})),
                text("done", 4, 2),
            ],
            dir.path(),
        );
        assert_eq!(
            result.events("mcp_tool_call_completed")[0]["output_excerpt"],
            completion
        );
        if fits {
            result.require_success();
            assert_eq!(tool_result(&result.requests[1], "mcp-call"), feedback);
            assert_eq!(
                result.events("tool_call_recorded")[0]["output_excerpt"],
                feedback
            );
        } else {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1);
            assert!(result.events("tool_call_recorded").is_empty());
        }
    }
}

#[test]
#[cfg(unix)]
fn mcp_reply_fields_protect_tool_reported_structured_errors() {
    let result = run_mcp_reply_fields("field_structured_error", Some("redact"));
    assert_protected_mcp_reply_fields(&result, false, &["structured neighbor"], false);
}

#[test]
#[cfg(unix)]
fn mcp_reply_fields_block_on_structured_content_with_safe_text() {
    assert_mcp_reply_fields_blocked("field_block_structured");
}

#[test]
#[cfg(unix)]
fn mcp_reply_fields_block_on_later_json_block_with_safe_structured_content() {
    assert_mcp_reply_fields_blocked("field_block_later_text");
}

#[test]
#[cfg(unix)]
fn mcp_reply_fields_block_json_tool_errors_before_any_excerpt_or_history() {
    assert_mcp_reply_fields_blocked("field_json_error");
}

#[test]
#[cfg(unix)]
fn mcp_reply_fields_block_structured_tool_errors_before_any_excerpt_or_history() {
    assert_mcp_reply_fields_blocked("field_structured_error");
}

#[cfg(unix)]
fn assert_mcp_reply_fields_blocked(mode: &str) {
    let result = run_mcp_reply_fields(mode, Some("block"));
    result.require_privacy_failure();
    assert_eq!(result.requests.len(), 1, "{mode}");
    let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
    assert_eq!(completed["call_id"], "mcp-call", "{mode}");
    assert_eq!(completed["ok"], false, "{mode}");
    assert_eq!(completed["output_excerpt"], "", "{mode}");
    result.excludes(&[
        "MCP_SYNTHETIC_STRUCTURED_ID",
        "MCP_SYNTHETIC_TEXT_ID",
        "structured neighbor",
        "clean structured neighbor",
        "safe earlier JSON neighbor",
        "text neighbor",
        "plain neighbor",
    ]);
}

#[test]
#[cfg(unix)]
fn mcp_reply_fields_privacy_off_keeps_joined_text_and_distinct_structured_value() {
    let result = run_mcp_reply_fields("field_copies", None);
    result.require_success();
    assert_eq!(result.requests.len(), 2);
    let expected = concat!(
        "plain neighbor\n",
        r#"{"private_id": "MCP_SYNTHETIC_STRUCTURED_ID", "label": "structured neighbor"}"#,
        "\n",
        r#"{"private_id": "MCP_SYNTHETIC_COPY_ID", "label": "distinct text copy neighbor"}"#,
        "\n",
        r#"{"private_id": "MCP_SYNTHETIC_TEXT_ID", "label": "text neighbor"}"#,
        "\n",
        r#"{"private_id":"MCP_SYNTHETIC_DISTINCT_STRUCTURED_ID","label":"distinct structured neighbor"}"#,
    );
    let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
    assert_eq!(completed["ok"], true);
    assert_eq!(completed["output_excerpt"], expected);
    assert_eq!(tool_result(&result.requests[1], "mcp-call"), expected);
    assert!(result.stderr.lines().any(|line| {
        line.contains(r#""target":"rmcp::service""#) && line.contains("MCP_SYNTHETIC_TEXT_ID")
    }));
}

#[cfg(unix)]
fn run_mcp_reply_fields(mode: &str, action: Option<&str>) -> Run {
    let policy = action.map(|action| {
        json!({"fields":[{
            "id":"fixture_reply_id","pointer":"/private_id","action":action
        }]})
    });
    let (result, _) = excerpted_mcp_run_with_cap(mode, None, policy, false, 512);
    result
}

#[cfg(unix)]
fn assert_protected_mcp_reply_fields(
    result: &Run,
    ok: bool,
    json_labels: &[&str],
    expect_plain_neighbor: bool,
) {
    result.require_success();
    assert_eq!(result.requests.len(), 2);
    let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
    assert_eq!(completed["call_id"], "mcp-call");
    assert_eq!(completed["ok"], ok);
    let excerpt = completed["output_excerpt"].as_str().unwrap();
    let retained = tool_result(&result.requests[1], "mcp-call");
    let history_payload = if ok {
        assert!(!retained.starts_with("error: "), "{retained}");
        retained
    } else {
        retained
            .strip_prefix("error: ")
            .expect("tool failure prefix")
    };
    for text in [excerpt, history_payload] {
        let blocks: Vec<Value> = text
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect();
        for label in json_labels {
            assert!(
                blocks.iter().any(|block| {
                    block["label"] == *label && block["private_id"] == "[REDACTED:FIELD]"
                }),
                "missing protected JSON with label {label}: {text}"
            );
        }
        if expect_plain_neighbor {
            assert!(text.lines().any(|line| line == "plain neighbor"), "{text}");
        }
    }
    result.excludes(&[
        "MCP_SYNTHETIC_STRUCTURED_ID",
        "MCP_SYNTHETIC_DISTINCT_STRUCTURED_ID",
        "MCP_SYNTHETIC_TEXT_ID",
        "MCP_SYNTHETIC_COPY_ID",
    ]);
}

#[cfg(unix)]
fn assert_protected_mcp_call(result: &Run, mode: &str) {
    assert_eq!(result.requests.len(), 2, "{mode}");
    let sent = result.events("mcp_tool_call_sent");
    let completed = result.events("mcp_tool_call_completed");
    assert_eq!(sent.len(), 1, "{mode}");
    assert_eq!(completed.len(), 1, "{mode}");
    for (field, expected) in [
        ("server", "fake"),
        ("tool", "echo"),
        ("call_id", "mcp-call"),
    ] {
        assert_eq!(sent[0][field], expected, "{mode}");
        assert_eq!(completed[0][field], expected, "{mode}");
    }
    let input = sent[0]["input_excerpt"].as_str().unwrap();
    assert!(
        input.starts_with(&format!(r#"{{"message":"{} [REDACTED:"#, "x".repeat(70))),
        "{mode}: {input}"
    );
    assert!(input.ends_with('…') && input.len() <= 96, "{mode}: {input}");
    assert_eq!(completed[0]["ok"], mode == "success");
    let safe_prefix = "x".repeat(83);
    let safe_payload = format!("{safe_prefix} [REDACTED:EMAIL]");
    let provider_result = tool_result(&result.requests[1], "mcp-call");
    assert!(
        provider_result.contains(&safe_payload),
        "{mode}: {provider_result}"
    );
    let output = completed[0]["output_excerpt"].as_str().unwrap();
    assert!(
        output.starts_with(&format!("{safe_prefix} [REDACTED")),
        "{mode}: {output}"
    );
    assert!(
        output.ends_with('…') && output.len() <= 96,
        "{mode}: {output}"
    );
}

#[test]
#[cfg(unix)]
fn protocol_mcp_error_keeps_failure_identity_without_raw_diagnostics() {
    let (legacy, _) = excerpted_mcp_run("protocol_error", None, None, false);
    assert!(legacy.stderr.contains("rpc-reject-canary@example.test"));
    let (protected, received) = excerpted_mcp_run("protocol_error", None, Some(email_pii()), false);
    assert_eq!(
        received["message"],
        format!("{} [REDACTED:EMAIL]", "x".repeat(70))
    );
    for result in [&legacy, &protected] {
        assert!(!result.status.success());
        assert_eq!(result.requests.len(), 1);
        let completed = result.events("mcp_tool_call_completed");
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0]["call_id"], "mcp-call");
        assert_eq!(completed[0]["server"], "fake");
        assert_eq!(completed[0]["tool"], "echo");
        assert_eq!(completed[0]["ok"], false);
        assert!(
            completed[0]["output_excerpt"]
                .as_str()
                .unwrap()
                .contains("failed")
        );
        assert_eq!(
            result.events("node_finished")[0]["failure"]["kind"],
            "executor_error"
        );
        assert_eq!(result.events("run_finished")[0]["ok"], false);
    }
    let protected_excerpt = protected.events("mcp_tool_call_completed")[0]["output_excerpt"]
        .as_str()
        .unwrap();
    assert!(protected_excerpt.contains("safe context for [REDACTED:EMAIL] before retry"));
    protected.excludes(&[
        "rpc-reject-canary",
        "server-stderr-canary",
        "sent-mcp-c",
        FIXTURE_SECRET,
    ]);
    assert_protocol_error_is_protected_before_excerpt_cap(protected_excerpt);
}

#[cfg(unix)]
fn assert_protocol_error_is_protected_before_excerpt_cap(wide: &str) {
    const MARKER: &str = "[REDACTED:EMAIL]";
    let end_marker = wide.find(MARKER).unwrap() + MARKER.len();
    let cap = u32::try_from(end_marker + '…'.len_utf8()).unwrap();
    let (protected, _) =
        excerpted_mcp_run_with_cap("protocol_error", None, Some(email_pii()), false, cap);
    let completed = protected.events("mcp_tool_call_completed");
    assert_eq!(completed[0]["ok"], false);
    assert_eq!(
        completed[0]["output_excerpt"],
        format!("{}…", &wide[..end_marker])
    );
    assert_eq!(
        protected.events("node_finished")[0]["failure"]["kind"],
        "executor_error"
    );
    protected.excludes(&["rpc-reject-canary", "server-stderr-canary"]);
}

#[test]
#[cfg(unix)]
fn completed_mcp_calls_keep_shared_stderr_metadata_under_both_privacy_scopes() {
    let (legacy, _) = excerpted_mcp_run("success", None, None, false);
    legacy.require_success();
    assert!(legacy.stderr.contains(MCP_STDERR_SENTINEL));
    assert!(legacy.stderr.lines().any(|line| {
        line.contains(r#""target":"rmcp::transport::async_rw""#)
            && line.contains("malformed-decoder-canary@example.test")
    }));

    for (pipeline, agent, protect_other_agent) in [
        (None, email_pii(), false),
        (Some(email_pii()), json!(false), false),
        (None, json!(false), true),
    ] {
        let caller_opts_out = agent == json!(false);
        let (result, received) =
            excerpted_mcp_run("success", pipeline, Some(agent), protect_other_agent);
        result.require_success();
        assert_eq!(result.requests.len(), 2);
        assert_eq!(result.events("mcp_tool_call_completed")[0]["ok"], true);
        assert_metadata_only_mcp_stderr(&result);
        assert!(!result.stderr.lines().any(|line| {
            line.contains(r#""target":"rmcp::"#)
                && (line.contains("sent-mcp-canary") || line.contains("returned-mcp-canary"))
        }));
        if caller_opts_out {
            assert!(
                tool_result(&result.requests[1], "mcp-call")
                    .contains("returned-mcp-canary@example.test")
            );
            assert!(
                received["message"]
                    .as_str()
                    .unwrap()
                    .ends_with("sent-mcp-canary@example.test")
            );
        }
        result.excludes(&[
            MCP_STDERR_SENTINEL,
            "server-stderr-canary",
            "malformed-decoder-canary",
        ]);
    }
}

#[test]
#[cfg(unix)]
fn agent_only_pii_suppresses_free_text_in_shared_mcp_discovery_failure() {
    let legacy = shared_mcp_discovery_failure(None, None);
    assert!(legacy.stderr.contains("DISCOVERY_DIAGNOSTIC_SENTINEL"));
    shared_mcp_discovery_failure(None, Some(email_pii()))
        .excludes(&["DISCOVERY_DIAGNOSTIC_SENTINEL", "server-stderr-canary"]);
}

#[test]
#[cfg(unix)]
fn pipeline_pii_suppresses_shared_mcp_diagnostics_when_sole_agent_opts_out() {
    shared_mcp_discovery_failure(Some(email_pii()), Some(json!(false)))
        .excludes(&["DISCOVERY_DIAGNOSTIC_SENTINEL", "server-stderr-canary"]);
}

#[cfg(unix)]
fn shared_mcp_discovery_failure(pipeline_pii: Option<Value>, agent_pii: Option<Value>) -> Run {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = mcp_plan(&upstream.url, dir.path(), "discovery_error");
    if let Some(pii) = pipeline_pii {
        plan["middleware"]["pii"] = pii;
    }
    if let Some(pii) = agent_pii {
        plan["agents"]["a"]["middleware"]["pii"] = pii;
    }
    let result = run_with_options(
        upstream,
        &plan,
        Vec::new(),
        dir.path(),
        RunOptions {
            trace_filter: MCP_TRACE_FILTER,
            ..RunOptions::default()
        },
    );
    assert!(!result.status.success());
    assert!(result.requests.is_empty());
    assert!(!dir.path().join("mcp.jsonl").exists());
    assert!(
        result.stderr.contains("fake"),
        "failure has server identity"
    );
    let crashed = result.events("mcp_server_crashed");
    assert_eq!(crashed.len(), 1);
    assert_eq!(crashed[0]["server"], "fake");
    let finished = result.events("run_finished");
    assert_eq!(finished[0]["ok"], false);
    assert_eq!(finished[0]["error"]["kind"], "mcp_server_failed");
    assert_eq!(finished[0]["error"]["server"], "fake");
    assert!(result.events("mcp_server_handshaked").is_empty());
    result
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

#[test]
fn agent_boundary_respond_retries_and_exhaustion_protect_instance_fields() {
    const PRIVATE: &str = "RESPOND_SYNTHETIC_ID";
    for protect in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &[]);
        plan["agents"]["a"]["output_schema"] = json!({
            "type":"object","properties":{"answer":{"type":"integer"}}
        });
        if protect {
            plan["agents"]["a"]["middleware"]["pii"] = field_pii("/answer/private_id", "redact");
        }
        let answer = json!({"answer":{"private_id":PRIVATE,"label":"safe answer sibling"}});
        let replies = ["invalid-first", "invalid-second", "invalid-last"]
            .map(|id| tool(id, "Respond", &answer));
        let result = run(upstream, &plan, replies.into(), dir.path());
        assert_eq!(result.requests.len(), 3);
        let failure = &result.events("node_finished")[0]["failure"];
        assert_eq!(failure["kind"], "output_schema_violation");
        let feedback = tool_result(&result.requests[1], "invalid-first");
        let args = result.requests[1]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find_map(|message| message["tool_calls"][0]["function"]["arguments"].as_str())
            .expect("retry retains the original tool-call pairing");
        let args: Value = serde_json::from_str(args).unwrap();
        assert_eq!(args["answer"]["label"], "safe answer sibling");
        assert_eq!(
            args["answer"]["private_id"],
            if protect { "[REDACTED:FIELD]" } else { PRIVATE }
        );
        assert!(feedback.contains("integer") || feedback.contains("/type"));
        assert!(failure["errors"][0].as_str().unwrap().contains("type"));
        if protect {
            result.excludes(&[PRIVATE]);
        } else {
            assert!(feedback.contains(PRIVATE));
            assert!(failure["errors"][0].as_str().unwrap().contains(PRIVATE));
        }
    }
}

#[test]
fn agent_boundary_respond_diagnoses_the_original_schema_violation() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &[]);
    plan["agents"]["a"]["middleware"]["pii"] = email_pii();
    plan["agents"]["a"]["output_schema"] = json!({
        "type":"object",
        "properties":{"contact":{"type":"string","pattern":"@"},"count":{"type":"integer"}}
    });
    let args = json!({"contact":"respond-fixture@example.test","count":"invalid count"});
    let result = run(
        upstream,
        &plan,
        vec![
            tool("invalid-answer", "Respond", &args),
            tool(
                "fixed-answer",
                "Respond",
                &json!({"contact":"safe@","count":2}),
            ),
        ],
        dir.path(),
    );
    result.require_success();
    let retry = tool_result(&result.requests[1], "invalid-answer");
    assert!(retry.contains("#/properties/count/type"), "{retry}");
    assert!(!retry.contains("contact"), "{retry}");
    result.excludes(&["respond-fixture@example.test"]);
}

#[test]
#[cfg(unix)]
fn agent_boundary_mcp_protocol_error_protects_data_and_keeps_siblings() {
    const PRIVATE: &str = "RPC_SYNTHETIC_ID";
    for action in [None, Some("redact"), Some("block")] {
        let policy = action.map(|action| field_pii("/private_id", action));
        let (result, _) =
            excerpted_mcp_run_with_cap("protocol_error_fields", None, policy, false, 512);
        assert_eq!(result.requests.len(), 1);
        let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
        assert_eq!(completed["call_id"], "mcp-call");
        assert_eq!(completed["ok"], false);
        let excerpt = completed["output_excerpt"].as_str().unwrap();
        if action == Some("block") {
            result.require_privacy_failure();
            assert_eq!(excerpt, "");
            result.excludes(&[PRIVATE, "safe RPC sibling"]);
        } else {
            assert_eq!(
                result.events("node_finished")[0]["failure"]["kind"],
                "executor_error"
            );
            if action.is_some() {
                assert_eq!(excerpt, "MCP server `fake` tool call `echo` failed");
                assert!(!result.stdout.contains("safe RPC sibling"));
                assert!(result.stderr.contains("safe RPC sibling"));
                assert!(result.stderr.contains("[REDACTED:FIELD]"));
                result.excludes(&[PRIVATE]);
            } else {
                assert_eq!(excerpt, "MCP server `fake` tool call `echo` failed");
                assert!(result.stderr.contains(PRIVATE));
                assert!(result.stderr.contains("safe RPC sibling"));
            }
        }
    }
}

fn run_typed_subagent_fixture(
    protect: bool,
    output_schema: Value,
    output_cap: Option<u32>,
    replies: Vec<Value>,
) -> Run {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &["subagent.child"]);
    let mut child = spec(&upstream.url, &[])["agents"]["a"].clone();
    child["middleware"]["pii"] = json!(false);
    child["output_schema"] = output_schema;
    plan["agents"]["child"] = child;
    plan["agents"]["a"]["policy"]["max_subagent_depth"] = json!(1);
    if let Some(cap) = output_cap {
        plan["agents"]["a"]["policy"]["max_tool_output_bytes"] = json!(cap);
    }
    if protect {
        plan["agents"]["a"]["middleware"]["pii"] = field_pii("/private_id", "redact");
    }
    run(upstream, &plan, replies, dir.path())
}

fn assert_typed_child_feedback(result: &Run, private_id: &str, capped: bool) {
    result.require_success();
    assert_eq!(result.requests.len(), 3);
    let feedback = tool_result(&result.requests[2], "parent-call");
    let full = json!({"private_id":private_id,"label":"safe child sibling"}).to_string();
    if capped {
        assert_eq!(feedback, format!("{}…", &full[..27]));
    } else {
        assert_eq!(feedback, full);
    }
    assert!(
        result
            .events("tool_call_recorded")
            .iter()
            .any(|event| { event["call_id"] == "parent-call" && event["output_excerpt"] == full })
    );
}

#[test]
fn agent_boundary_subagent_output_uses_parent_fields_before_parent_feedback() {
    const PRIVATE: &str = "CHILD_SYNTHETIC_ID";
    for (protect, constrained, capped) in [
        (false, true, false),
        (false, false, true),
        (true, false, false),
        (true, true, false),
        (true, false, true),
    ] {
        let mut schema = json!({
            "type":"object","properties":{"private_id":{"type":"string"},"label":{"type":"string"}},
            "required":["private_id","label"]
        });
        if constrained {
            schema["properties"]["private_id"]["pattern"] = json!("^CHILD_");
        }
        let answer = json!({"private_id":PRIVATE,"label":"safe child sibling"});
        let result = run_typed_subagent_fixture(
            protect,
            schema,
            capped.then_some(30),
            vec![
                tool(
                    "parent-call",
                    "subagent_child",
                    &json!({"prompt":"return fixture"}),
                ),
                tool("child-respond", "Respond", &answer),
                text("parent done", 4, 2),
            ],
        );
        let events = result.events("tool_call_recorded");
        assert!(
            events
                .iter()
                .any(|event| event["call_id"] == "child-respond")
        );
        if protect && (constrained || capped) {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 2);
            assert!(events.iter().all(|event| event["call_id"] != "parent-call"));
            assert_eq!(result.events("subagent_completed").len(), 1);
        } else {
            let expected = if protect { "[REDACTED:FIELD]" } else { PRIVATE };
            assert_typed_child_feedback(&result, expected, capped);
        }
        if protect {
            assert!(
                result
                    .requests
                    .iter()
                    .all(|request| !request.to_string().contains(PRIVATE))
            );
        }
    }
}

#[test]
fn agent_boundary_subagent_schema_failure_uses_safe_parent_metadata() {
    const PRIVATE: &str = "CHILD_INVALID_SYNTHETIC_ID";
    for protect in [false, true] {
        let schema = json!({
            "type":"object","properties":{"private_id":{"type":"integer"}},
            "required":["private_id"]
        });
        let args = json!({"private_id":PRIVATE});
        let result = run_typed_subagent_fixture(
            protect,
            schema,
            None,
            vec![
                tool(
                    "child-invalid",
                    "subagent_child",
                    &json!({"prompt":"return fixture"}),
                ),
                tool("invalid-1", "Respond", &args),
                tool("invalid-2", "Respond", &args),
                tool("invalid-3", "Respond", &args),
                text("parent done", 4, 2),
            ],
        );
        result.require_success();
        assert_eq!(result.requests.len(), 5);
        assert!(tool_result(&result.requests[2], "invalid-1").contains(PRIVATE));
        let failed = result.events("subagent_failed");
        assert_eq!(failed.len(), 1);
        let error = failed[0]["error"].as_str().unwrap();
        let feedback = tool_result(&result.requests[4], "child-invalid");
        assert!(feedback.contains(error));
        assert_eq!(error.contains(PRIVATE), !protect);
        assert!(error.contains("output_schema"));
    }
}

#[test]
fn agent_boundary_grep_protects_full_matching_line_before_clipping() {
    const PATH_PART: &str = "synthetic-root@example.test";
    const CHILD_DIR: &str = "subdirectory@example.test";
    const OVERSIZED: &str = "oversized-fixture@example.test";
    const LINE: &str = "split-search-canary@example.test";
    let separator = std::path::MAIN_SEPARATOR;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join(PATH_PART);
    std::fs::create_dir(&root).unwrap();
    let prefix = format!("needle {}", "x".repeat(475));
    std::fs::write(
        root.join("fixture.txt"),
        format!("{prefix} {LINE}\nneedle safe sibling\n"),
    )
    .unwrap();
    std::fs::create_dir(root.join(CHILD_DIR)).unwrap();
    std::fs::write(
        root.join(CHILD_DIR).join("child.txt"),
        "needle nested sibling\n",
    )
    .unwrap();
    std::fs::File::create(root.join(OVERSIZED))
        .unwrap()
        .set_len(11 * 1024 * 1024)
        .unwrap();

    for protect in [false, true] {
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["Grep"]);
        plan["agents"]["a"]["policy"]["roots"] = json!([root]);
        if protect {
            plan["agents"]["a"]["middleware"]["pii"] = email_pii();
        }
        let result = run(
            upstream,
            &plan,
            vec![
                tool("grep-fixture", "Grep", &json!({"pattern":"needle"})),
                text("done", 4, 2),
            ],
            dir.path(),
        );
        result.require_success();
        let feedback = tool_result(&result.requests[1], "grep-fixture");
        assert!(feedback.contains("fixture.txt:2:needle safe sibling"));
        if protect {
            assert!(feedback.starts_with(&format!("fixture.txt:1:{prefix} [REDACTED:EMAIL]")));
            assert!(feedback.contains(&format!(
                "[REDACTED:EMAIL]{separator}child.txt:1:needle nested sibling"
            )));
            result.excludes(&[PATH_PART, CHILD_DIR, OVERSIZED, "split-search-"]);
        } else {
            assert!(feedback.starts_with(&format!("fixture.txt:1:{prefix} split-search-")));
            assert!(feedback.contains("[line truncated]"));
            assert!(feedback.contains(&format!(
                "{CHILD_DIR}{separator}child.txt:1:needle nested sibling"
            )));
            assert!(result.stderr.contains(PATH_PART));
            assert!(result.stderr.contains(OVERSIZED));
        }
    }
}

#[test]
fn agent_boundary_provider_checks_canonical_endpoint_before_starting_request() {
    for pattern in [None, Some(r"^127\.0\.0\.1$"), Some(r"/v1/$")] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let noncanonical = upstream.url.replace("127.0.0.1", "127.1");
        let mut plan = spec(&noncanonical, &[]);
        if let Some(pattern) = pattern {
            plan["agents"]["a"]["middleware"]["pii"] =
                host_privacy("canonical_destination", pattern);
        }
        let result = run(upstream, &plan, vec![text("done", 4, 2)], dir.path());
        if pattern.is_some() {
            result.require_privacy_failure();
            assert!(result.requests.is_empty());
            assert!(result.llm_lifecycle().is_empty());
        } else {
            result.require_success();
            assert_eq!(result.requests.len(), 1);
        }
    }
}

#[test]
fn agent_boundary_provider_protects_metadata_and_preserves_authentication() {
    const PRIVATE: &str = "header-canary@example.test";
    for pointer in [
        None,
        Some("/headers/x-fixture-field"),
        Some("/headers/X-Fixture-Field"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &[]);
        plan["agents"]["a"]["headers"] = json!({
            "aUTHORIZATION":"Bearer synthetic-auth@example.test",
            "X-Fixture-Context":format!("before {PRIVATE} after"),
            "X-Fixture-Field":"synthetic metadata ID",
            "X-Fixture-Sibling":"keep synthetic sibling"
        });
        if let Some(pointer) = pointer {
            let mut pii = email_pii();
            pii["fields"] = field_pii(pointer, "redact")["fields"].clone();
            plan["agents"]["a"]["middleware"]["pii"] = pii;
        }
        let result = run(upstream, &plan, vec![text("done", 4, 2)], dir.path());
        result.require_success();
        let [headers] = result.request_headers.as_slice() else {
            panic!("exactly one request reaches loopback");
        };
        assert_eq!(
            headers["authorization"],
            ["Bearer synthetic-auth@example.test"]
        );
        assert_eq!(headers["x-fixture-sibling"], ["keep synthetic sibling"]);
        let field = if pointer.is_some() {
            "[REDACTED:FIELD]"
        } else {
            "synthetic metadata ID"
        };
        assert_eq!(headers["x-fixture-field"], [field]);
        let context = if pointer.is_some() {
            "[REDACTED:EMAIL]"
        } else {
            PRIVATE
        };
        assert_eq!(
            headers["x-fixture-context"],
            [format!("before {context} after")]
        );
    }
}

#[test]
fn agent_boundary_provider_treats_host_header_as_destination_identity() {
    for protect in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &[]);
        plan["agents"]["a"]["headers"]["HoSt"] = json!("loopback-fixture.test");
        if protect {
            plan["agents"]["a"]["middleware"]["pii"] = field_pii("/headers/host", "redact");
        }
        let result = run(upstream, &plan, vec![text("done", 4, 2)], dir.path());
        if protect {
            result.require_privacy_failure();
            assert!(result.requests.is_empty());
            assert!(result.llm_lifecycle().is_empty());
        } else {
            result.require_success();
            assert_eq!(result.request_headers[0]["host"], ["loopback-fixture.test"]);
        }
    }
}

#[test]
fn agent_boundary_provider_checks_completion_and_probe_routes_before_any_request() {
    for (pattern, blocked) in [
        (None, false),
        (Some(r"unmatched-route-fixture"), false),
        (Some(r"/chat/completions$"), true),
        (Some(r"/models$"), true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start().capture_all_routes();
        let mut plan = spec(&upstream.url, &[]);
        plan["agents"]["a"]["provider"] = json!("openrouter");
        plan["agents"]["a"]["effort"] = json!("LOW");
        if let Some(pattern) = pattern {
            plan["agents"]["a"]["middleware"]["pii"] = host_privacy("route", pattern);
        }
        let result = run(
            upstream,
            &plan,
            vec![json!({"data":[]}), text("done", 4, 2)],
            dir.path(),
        );
        if blocked {
            result.require_privacy_failure();
            assert!(result.request_lines.is_empty());
            assert!(result.llm_lifecycle().is_empty());
        } else {
            result.require_success();
            assert_eq!(
                result.request_lines,
                [
                    "GET /v1/models HTTP/1.1",
                    "POST /v1/chat/completions HTTP/1.1"
                ]
            );
            assert!(
                result
                    .request_headers
                    .iter()
                    .all(|headers| { headers["authorization"] == ["Bearer fixture-key"] })
            );
        }
    }
}

#[test]
fn agent_boundary_provider_checks_ollama_environment_route() {
    for protect in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start().capture_all_routes();
        let host = upstream.url.replace("/v1", "/private-route-fixture/v1");
        let mut plan = spec(&upstream.url, &[]);
        let agent = plan["agents"]["a"].as_object_mut().unwrap();
        agent.remove("base_url");
        agent.remove("headers");
        agent.insert("provider".into(), json!("ollama"));
        agent.insert("model".into(), json!("local"));
        if protect {
            agent.insert(
                "middleware".into(),
                json!({"pii":host_privacy("route", r"/private-route-fixture/api/chat$")}),
            );
        }
        let result = run_with_options(
            upstream,
            &plan,
            vec![json!({
                "model":"local","message":{"role":"assistant","content":"done"},
                "done":true,"done_reason":"stop","prompt_eval_count":4,"eval_count":2,
            })],
            dir.path(),
            RunOptions {
                ollama_host: Some(&host),
                ..RunOptions::default()
            },
        );
        if protect {
            result.require_privacy_failure();
            assert!(result.request_lines.is_empty());
            assert!(result.llm_lifecycle().is_empty());
            result.excludes(&["private-route-fixture"]);
        } else {
            result.require_success();
            assert_eq!(
                result.request_lines,
                ["POST /private-route-fixture/api/chat HTTP/1.1"]
            );
        }
    }
}

#[test]
fn agent_boundary_provider_distinguishes_header_literals_from_secrets_in_routes() {
    const VALUE: &str = "tenant-fixture-r6q2b";
    for (protect, declared_secret, auth_literal) in [
        (false, true, true),
        (true, false, false),
        (true, true, false),
        (true, true, true),
        (true, false, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start().capture_all_routes();
        let url = upstream.url.replace("/v1", &format!("/{VALUE}/v1"));
        let authorization = if auth_literal {
            format!("Bearer {VALUE}")
        } else {
            "Bearer fixture-key".into()
        };
        let mut plan = spec(&url, &[]);
        let auth = if declared_secret && auth_literal {
            json!({"$secret":"ORNO_ROUTE_FIXTURE_SECRET","prefix":"Bearer "})
        } else {
            json!(authorization)
        };
        plan["agents"]["a"]["headers"] = json!({
            "aUTHORIZATION": auth,
            "X-Tenant": VALUE,
        });
        if protect {
            plan["agents"]["a"]["middleware"]["pii"] = email_pii();
        }
        let result = run_with_options(
            upstream,
            &plan,
            vec![text("done", 4, 2)],
            dir.path(),
            RunOptions {
                declared_secret: declared_secret.then_some(VALUE),
                ..RunOptions::default()
            },
        );
        if protect && (declared_secret || auth_literal) {
            result.require_privacy_failure();
            assert!(result.request_lines.is_empty());
            assert!(result.llm_lifecycle().is_empty());
        } else {
            result.require_success();
            assert_eq!(
                result.request_lines,
                [format!("POST /{VALUE}/v1/chat/completions HTTP/1.1")]
            );
            assert_eq!(result.request_headers[0]["authorization"], [authorization]);
            assert_eq!(result.request_headers[0]["x-tenant"], [VALUE]);
        }
        result.excludes(&[VALUE]);
    }
}
