//! Opt-in behavior at the production CLI, transport, and tool boundaries.

use std::collections::VecDeque;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::thread;
use std::time::Duration;

use assert_cmd::Command;
use serde_json::{Value, json};

const MODEL: &str = "gpt-5-mini";
const PROVIDER_KEY: &str = "fixture-key";
const DEFAULT_TASK: &str = "Synthetic task safe@example.test";
const SHORT_TIMEOUT: Duration = Duration::from_secs(15);

struct Upstream {
    url: String,
    listener: TcpListener,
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
        }
    }

    fn serve(self, replies: Vec<Value>, stop: &std::sync::mpsc::Receiver<()>) -> Vec<String> {
        let mut replies = VecDeque::from(replies);
        let mut requests = Vec::new();
        loop {
            match self.listener.accept() {
                Ok((socket, _)) => {
                    let reply = replies.pop_front();
                    requests.push(exchange(socket, reply.as_ref()));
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

fn exchange(mut socket: TcpStream, reply: Option<&Value>) -> String {
    socket.set_read_timeout(Some(SHORT_TIMEOUT)).unwrap();
    socket.set_write_timeout(Some(SHORT_TIMEOUT)).unwrap();
    let mut reader = BufReader::new(&mut socket);
    let mut first = String::new();
    reader.read_line(&mut first).unwrap();
    assert_eq!(first.trim_end(), "POST /v1/chat/completions HTTP/1.1");

    let mut length = None;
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
        if let Some((name, val)) = header.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = Some(val.trim().parse().unwrap());
        }
    }
    let mut body = vec![0; length.expect("JSON request has a Content-Length")];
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
    request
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
                "on_parse_error":"fail"
            }
        }}
    })
}

struct Run {
    status: std::process::ExitStatus,
    stdout: String,
    stderr: String,
    envelopes: Vec<Value>,
    requests: Vec<Value>,
}

impl Run {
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

    fn output(&self) -> &Value {
        &self.events("run_finished")[0]["output"]
    }

    fn excludes(&self, canaries: &[&str]) {
        let provider = serde_json::to_string(&self.requests).unwrap();
        for canary in canaries {
            assert!(!self.stdout.contains(canary), "event leaked {canary}");
            assert!(!self.stderr.contains(canary), "diagnostic leaked {canary}");
            assert!(
                !provider.contains(canary),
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
}

impl Default for RunOptions<'_> {
    fn default() -> Self {
        Self {
            task: DEFAULT_TASK,
            excerpt_bytes: 2048,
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
    let file = cwd.join("pipeline.js");
    let task = json!(options.task);
    std::fs::write(
        &file,
        format!(
            r"export function plan() {{ return {spec}; }}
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
    let output = Command::cargo_bin("orno")
        .unwrap()
        .current_dir(cwd)
        .args([
            "run",
            "--stderr-tail-bytes",
            &options.excerpt_bytes.to_string(),
        ])
        .arg(file)
        .env_remove("ORNO_TEST_LLM_TRANSPORT")
        .env_remove("OPENAI_API_KEY")
        .env("NO_PROXY", "127.0.0.1")
        .env("no_proxy", "127.0.0.1")
        .env("RUST_LOG", "orno_core=trace,orno=trace,rmcp=trace")
        .timeout(SHORT_TIMEOUT)
        .output();
    drop(stop);
    let request_bodies = server.join().expect("fixture server completed");
    let requests = request_bodies
        .iter()
        .map(|body| serde_json::from_str(body).expect("provider request is JSON"))
        .collect();
    let output = output.expect("execute CLI");
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    let envelopes = stdout
        .lines()
        .map(|line| serde_json::from_str(line).expect("event stream is NDJSON"))
        .collect();
    Run {
        status: output.status,
        stdout,
        stderr,
        envelopes,
        requests,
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
