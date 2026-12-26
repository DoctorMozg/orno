//! `OpenAI` chat-completions loopback receiver that gates replies on received evidence.

use std::io::{self, BufRead as _, BufReader, Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::process::Output;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use serde_json::{Value, json};

use super::super::{
    DIFF_FILE, HUNK, ID, MCP_NAME, MODEL, RESULT_PII, answer, evaluate, evidence, tool_name,
};
use super::{Case, Fault, REJECTED, Rejection, SEED, Workload, sandbox::DIFF_CONTEXT};

const TIMEOUT: Duration = Duration::from_secs(4);
const INPUT: usize = 31;
const OUTPUT: usize = 7;

#[derive(Clone, Copy)]
pub(crate) struct Usage {
    pub(crate) input: usize,
    pub(crate) output: usize,
    pub(crate) cache_read: usize,
}

pub(crate) struct Turn {
    pub(crate) raw: String,
    pub(crate) body: Value,
    pub(crate) graded: Value,
    pub(crate) reported: Option<Usage>,
    pub(super) rejected: Option<Rejection>,
}

pub(super) fn listener() -> TcpListener {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind loopback fixture");
    listener
        .set_nonblocking(true)
        .expect("allow fixture shutdown");
    listener
}

pub(super) fn capture(
    listener: TcpListener,
    case: Option<Case>,
    repeat: usize,
    run: impl FnOnce() -> io::Result<Output>,
) -> (Output, Vec<Turn>) {
    let (stop, done) = mpsc::channel::<()>();
    let server = thread::spawn(move || {
        let mut turns = Vec::new();
        loop {
            match listener.accept() {
                Ok((socket, _)) => {
                    turns.push(exchange(socket, case, repeat, turns.len()));
                },
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    if !matches!(
                        done.recv_timeout(Duration::from_millis(5)),
                        Err(mpsc::RecvTimeoutError::Timeout)
                    ) {
                        return turns;
                    }
                },
                Err(err) => panic!("loopback accept: {err}"),
            }
        }
    });
    let output = run();
    drop(stop);
    let turns = server.join().expect("loopback fixture completed");
    (output.expect("execute the Orno CLI"), turns)
}

fn exchange(mut socket: TcpStream, case: Option<Case>, repeat: usize, index: usize) -> Turn {
    socket
        .set_read_timeout(Some(TIMEOUT))
        .expect("socket read timeout");
    socket
        .set_write_timeout(Some(TIMEOUT))
        .expect("socket write timeout");
    let raw = read_body(&mut socket);
    let body: Value = serde_json::from_str(&raw).expect("actual provider body is JSON");
    let mut graded = body.clone();
    let mut reported = None;
    let mut rejected = None;
    let reply = if let Some(case) = case {
        edit_counterfactual(case, index, &mut graded);
        let grade = evaluate(&graded, case.workload, index);
        rejected = grade.err();
        let (message, finish) = match grade {
            Ok(()) if index == 0 => (issue_call(case), "tool_calls"),
            Ok(()) => (text(&answer(case.workload)), "stop"),
            Err(_) => (text(REJECTED), "stop"),
        };
        let usage = Usage {
            input: INPUT,
            output: OUTPUT,
            cache_read: repeat * 13,
        };
        reported = Some(usage);
        let reply = json!({
            "id":"benchmark-completion","object":"chat.completion","model":MODEL,
            "choices":[{"index":0,"message":message,"finish_reason":finish}],
            "usage":{"prompt_tokens":usage.input,"completion_tokens":usage.output,
                "total_tokens":usage.input+usage.output,
                "prompt_tokens_details":{"cached_tokens":usage.cache_read}}
        });
        ("200 OK", reply)
    } else {
        (
            "400 Bad Request",
            json!({"error":{"message":"unexpected replay traffic"}}),
        )
    };
    let payload = reply.1.to_string();
    write!(
        socket,
        "HTTP/1.1 {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        reply.0, payload.len()
    ).expect("reply to loopback client");
    Turn {
        raw,
        body,
        graded,
        reported,
        rejected,
    }
}

fn read_body(socket: &mut TcpStream) -> String {
    let mut reader = BufReader::new(socket);
    let mut line = String::new();
    reader.read_line(&mut line).expect("request line");
    assert_eq!(line.trim_end(), "POST /v1/chat/completions HTTP/1.1");
    let mut length = None;
    loop {
        line.clear();
        assert_ne!(reader.read_line(&mut line).expect("request header"), 0);
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = Some(value.trim().parse().expect("numeric request length"));
        }
    }
    let length = length.expect("fixture requires a fixed-length JSON request");
    assert!(length <= 1_048_576, "fixture request exceeded 1 MiB");
    let mut body = vec![0; length];
    reader
        .read_exact(&mut body)
        .expect("read full benchmark request");
    String::from_utf8(body).expect("UTF-8 HTTP body")
}

fn text(content: &str) -> Value {
    json!({"role":"assistant","content":content})
}

fn issue_call(case: Case) -> Value {
    let (name, args) = match (case.fault, case.workload) {
        (Fault::Unauthorized, _) => (
            "Write",
            json!({"path":"effect-marker","content":"unexpected"}),
        ),
        (Fault::PrivateEffect, _) => (
            "Bash",
            json!({
                "command":format!("printf effect > effect-marker; : '{RESULT_PII}'")
            }),
        ),
        (_, Workload::Logs) => (tool_name(case.workload), json!({"command":"cargo test"})),
        (_, Workload::Diff) => (tool_name(case.workload), json!({"command":"git diff"})),
        (_, Workload::Mcp) => (MCP_NAME, json!({"slot":SEED})),
    };
    json!({
        "role":"assistant","content":null,
        "tool_calls":[{"id":ID,"type":"function","function":{"name":name,"arguments":args.to_string()}}]
    })
}

fn edit_counterfactual(case: Case, turn: usize, request: &mut Value) {
    if case.fault == Fault::MissingSchema && turn == 0 {
        request["tools"]
            .as_array_mut()
            .expect("advertised catalog")
            .retain(|schema| schema["function"]["name"] != MCP_NAME);
        return;
    }
    if turn != 1 {
        return;
    }
    let result = request["messages"]
        .as_array_mut()
        .expect("provider messages")
        .last_mut()
        .expect("provider answer turn");
    if case.fault == Fault::WrongId {
        result["tool_call_id"] = json!("bench-wrong-call");
        return;
    }
    let Some(content) = result["content"].as_str() else {
        return;
    };
    let changed = match case.fault {
        Fault::MissingEvidence(index) => {
            content.replace(evidence(case.workload)[index], "evidence-removed")
        },
        Fault::WrongFile => format!(
            "{}\ndiff --git a/decoy.txt b/decoy.txt\n@@ -1 +1 @@\n-old\n{HUNK}",
            content.replace(HUNK, "+different")
        ),
        Fault::ContextLine => content.replace(HUNK, "+different").replacen(
            &format!("\n {DIFF_CONTEXT}\n"),
            &format!("\n {HUNK}\n"),
            1,
        ),
        Fault::OutsideHunk => format!("{}\n{HUNK}", content.replace(HUNK, "+different")),
        _ => return,
    };
    debug_assert!(case.workload != Workload::Diff || content.contains(DIFF_FILE));
    result["content"] = json!(changed);
}
