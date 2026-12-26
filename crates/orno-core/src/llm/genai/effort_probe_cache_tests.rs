use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use rstest::rstest;
use serde_json::{Value, json};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::test_support::{
    FAST, SONNET, SONNET_PROBE, answer, high_only_capabilities, transport_for,
};
use crate::llm::{Effort, EndpointOverride, LlmRequest, LlmTransport};
use crate::pipeline::RetryPolicy;

/// One byte over the transport's 16 MiB metadata cap.
const OVERSIZED_PROBE_PADDING: usize = 16 * 1024 * 1024 + 1;

fn sonnet_at_max(base_url: String) -> LlmRequest {
    let mut req = LlmRequest::from_prompt("anthropic", SONNET, "hi");
    req.endpoint = Some(Arc::new(EndpointOverride {
        base_url: Some(base_url),
        headers: BTreeMap::new(),
    }));
    req.retry = RetryPolicy {
        max_attempts: 1,
        ..FAST
    };
    req.effort = Some(Effort::Max);
    req
}

/// How the first metadata probe fails before any capabilities arrive.
#[derive(Clone, Copy, Debug)]
enum Breakage {
    Unavailable,
    ConnectionDropped,
    TruncatedBody,
}

impl Breakage {
    fn reply(self) -> &'static [u8] {
        match self {
            Self::Unavailable => {
                b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
            },
            // Closing without a status line is what a dropped upstream looks like.
            Self::ConnectionDropped => b"",
            Self::TruncatedBody => {
                b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 4096\r\nconnection: close\r\n\r\n{\"id\":"
            },
        }
    }
}

/// Loopback HTTP/1.1 server whose first probe can break; other probes answer
/// with high-only capabilities and every chat call answers.
struct FlakyServer {
    port: u16,
    probes: Arc<AtomicUsize>,
    efforts: Arc<Mutex<Vec<Value>>>,
    stop: Arc<AtomicBool>,
}

impl FlakyServer {
    fn start(breakage: Breakage) -> Self {
        Self::listen(TcpListener::bind("127.0.0.1:0").unwrap(), Some(breakage))
    }

    fn listen(listener: TcpListener, breakage: Option<Breakage>) -> Self {
        // Polled so the accept thread sees `stop` and exits with the test.
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let probes = Arc::new(AtomicUsize::new(0));
        let efforts = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let (seen, sent, stopped) = (Arc::clone(&probes), Arc::clone(&efforts), Arc::clone(&stop));
        thread::spawn(move || {
            while !stopped.load(Ordering::SeqCst) {
                let Ok((conn, _)) = listener.accept() else {
                    thread::sleep(Duration::from_millis(5));
                    continue;
                };
                // An error means the client hung up; the next connection is served as usual.
                serve(conn, breakage, &seen, &sent).ok();
            }
        });
        Self {
            port,
            probes,
            efforts,
            stop,
        }
    }

    fn base_url(&self) -> String {
        format!("http://127.0.0.1:{}/v1", self.port)
    }

    fn probes(&self) -> usize {
        self.probes.load(Ordering::SeqCst)
    }

    fn sent_efforts(&self) -> Vec<Value> {
        self.efforts.lock().unwrap().clone()
    }
}

impl Drop for FlakyServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
    }
}

fn serve(
    mut conn: TcpStream,
    breakage: Option<Breakage>,
    probes: &AtomicUsize,
    efforts: &Mutex<Vec<Value>>,
) -> std::io::Result<()> {
    conn.set_nonblocking(false)?;
    // A client that never finishes its request must not hang the test.
    conn.set_read_timeout(Some(Duration::from_secs(5)))?;
    let (request_line, body) = read_request(&conn)?;
    let reply = if request_line.starts_with(&format!("GET {SONNET_PROBE} ")) {
        let first = probes.fetch_add(1, Ordering::SeqCst) == 0;
        if first && let Some(breakage) = breakage {
            return conn.write_all(breakage.reply());
        }
        high_only_capabilities()
    } else {
        let sent: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        efforts
            .lock()
            .unwrap()
            .push(sent["output_config"]["effort"].clone());
        answer("anthropic")
    };
    let reply = reply.to_string();
    write!(
        conn,
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{reply}",
        reply.len()
    )
}

/// The request line and body of one HTTP/1.1 request.
fn read_request(conn: &TcpStream) -> std::io::Result<(String, Vec<u8>)> {
    let mut reader = BufReader::new(conn);
    let mut request_line = String::new();
    reader.read_line(&mut request_line)?;
    let mut length = 0;
    let mut line = String::new();
    while reader.read_line(&mut line)? > 0 && !line.trim_end().is_empty() {
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse().unwrap();
        }
        line.clear();
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body)?;
    Ok((request_line, body))
}

// Sonnet's documented table offers `max` and the probe only `high`, so each sent level names its source.
#[rstest]
#[case::unavailable_503(Breakage::Unavailable)]
#[case::connection_dropped(Breakage::ConnectionDropped)]
#[case::truncated_body(Breakage::TruncatedBody)]
#[tokio::test]
async fn transient_probe_failure_is_probed_again_on_the_next_call(#[case] breakage: Breakage) {
    let server = FlakyServer::start(breakage);
    let transport = transport_for("anthropic");
    let req = sonnet_at_max(server.base_url());

    transport
        .complete(req.clone())
        .await
        .expect("the first call falls back to the documented levels");
    transport
        .complete(req)
        .await
        .expect("the second call uses the probed levels");

    assert_eq!(
        server.probes(),
        2,
        "a failed probe was cached as a definitive answer"
    );
    assert_eq!(server.sent_efforts(), [json!("max"), json!("high")]);
}

#[tokio::test]
async fn oversized_probe_answer_is_a_cached_definitive_miss() {
    let server = MockServer::start().await;
    let mut oversized = high_only_capabilities().to_string();
    oversized.push_str(&" ".repeat(OVERSIZED_PROBE_PADDING));
    Mock::given(method("GET"))
        .and(path(SONNET_PROBE))
        .respond_with(ResponseTemplate::new(200).set_body_raw(oversized, "application/json"))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .respond_with(ResponseTemplate::new(200).set_body_json(answer("anthropic")))
        .mount(&server)
        .await;
    let transport = transport_for("anthropic");
    let req = sonnet_at_max(format!("{}/v1", server.uri()));

    transport.complete(req.clone()).await.expect("first call");
    transport.complete(req).await.expect("second call");

    let seen = server.received_requests().await.unwrap();
    let probes = seen.iter().filter(|r| r.url.path() == SONNET_PROBE).count();
    let sent: Vec<Value> = seen
        .iter()
        .filter(|r| r.url.path() == "/v1/messages")
        .map(|r| r.body_json::<Value>().unwrap()["output_config"]["effort"].clone())
        .collect();
    assert_eq!(probes, 1, "a definitive miss is probed once");
    assert_eq!(
        sent,
        [json!("max"), json!("max")],
        "the oversized answer was used"
    );
}
