//! A fake model provider that serves canned replies and keeps the requests it saw.

use std::collections::VecDeque;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::{TcpListener, TcpStream};

use super::*;

pub(super) struct Upstream {
    pub(super) url: String,
    listener: TcpListener,
    expected_line: Option<&'static str>,
}

pub(super) struct UpstreamRequest {
    pub(super) line: String,
    pub(super) body: String,
    pub(super) headers: BTreeMap<String, Vec<String>>,
}

impl Upstream {
    pub(super) fn start() -> Self {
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

    pub(super) fn capture_all_routes(mut self) -> Self {
        self.expected_line = None;
        self
    }

    pub(super) fn serve(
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

pub(super) fn response(message: &Value, finish_reason: &str, input: u64, output: u64) -> Value {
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

pub(super) fn text(content: &str, input: u64, output: u64) -> Value {
    response(
        &json!({"role":"assistant","content":content}),
        "stop",
        input,
        output,
    )
}

pub(super) fn tool(id: &str, name: &str, args: &Value) -> Value {
    response(
        &json!({"role":"assistant","content":null,"tool_calls":[tool_call(id, name, args)]}),
        "tool_calls",
        4,
        2,
    )
}

pub(super) fn tool_call(id: &str, name: &str, args: &Value) -> Value {
    json!({
        "id":id, "type":"function",
        "function":{"name":name,"arguments":args.to_string()}
    })
}
