mod args;
mod body;
mod deadlines;
mod privacy;
mod redirects;
mod resolver;

use super::response::MAX_BODY_BYTES;
use super::*;
use crate::events::ToolDenialCode;
use crate::test_support::scoped_dispatch::scoped_dispatch;
use crate::tool::net_guard::{DomainRules, HostResolver};
use rstest::rstest;
use serde_json::json;
use std::net::IpAddr;

/// Maps every hostname to one fixed address.
#[derive(Debug)]
struct FixedResolver(IpAddr);

#[async_trait]
impl HostResolver for FixedResolver {
    async fn resolve(&self, _host: &str) -> std::io::Result<Vec<IpAddr>> {
        Ok(vec![self.0])
    }
}

fn loopback_handler() -> WebFetchHandler {
    WebFetchHandler::for_test(Arc::new(FixedResolver(IpAddr::from([127, 0, 0, 1]))))
}

/// Server that 302s every GET to `location`, with `{port}` replaced
/// by the server's own port.
async fn server_redirecting_to(location: &str) -> wiremock::MockServer {
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    let location = location.replace("{port}", &server.address().port().to_string());
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(302).insert_header("Location", location))
        .mount(&server)
        .await;
    server
}

#[derive(Debug)]
struct SyntheticAnswers {
    ips: Vec<IpAddr>,
    delay: Duration,
    completed: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl HostResolver for SyntheticAnswers {
    async fn resolve(&self, host: &str) -> std::io::Result<Vec<IpAddr>> {
        assert!(matches!(host, "fixture.test" | "body.test"), "{host}");
        tokio::time::sleep(self.delay).await;
        self.completed
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(self.ips.clone())
    }
}

async fn body_fixture(
    chunks: Vec<Vec<u8>>,
    body_delay: Duration,
    terminator: Option<&'static [u8]>,
) -> (
    String,
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Receiver<std::time::Instant>,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://body.test:{}/summary",
        listener.local_addr().unwrap().port()
    );
    let (headers_sent, headers_received) = tokio::sync::oneshot::channel();
    let (write_started, write_received) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let (socket, _) = listener.accept().await?;
        let mut socket = BufReader::new(socket);
        let mut line = String::new();
        loop {
            if socket.read_line(&mut line).await? == 0 || line == "\r\n" {
                break;
            }
            line.clear();
        }

        let socket = socket.get_mut();
        socket.write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
        ).await?;
        let _ = headers_sent.send(());
        tokio::time::sleep(body_delay).await;
        let mut body = Vec::new();
        for chunk in chunks {
            body.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
            body.extend_from_slice(&chunk);
            body.extend_from_slice(b"\r\n");
        }
        body.extend_from_slice(terminator.unwrap_or_default());
        let _ = write_started.send(std::time::Instant::now());
        socket.write_all(&body).await?;
        if terminator.is_none() {
            std::future::pending::<()>().await;
        }
        Ok(())
    });
    (url, headers_received, write_received, task)
}
