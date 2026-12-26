use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_core::Stream;
use rmcp::model::{ClientJsonRpcMessage, ClientNotification, InitializedNotification};
use rmcp::transport::streamable_http_client::{
    AuthRequiredError, InsufficientScopeError, StreamableHttpClient as _, StreamableHttpError,
    StreamableHttpPostResponse,
};

use super::super::driver::InstalledCredentials;
use super::super::tests::{redactor_with_oauth, spawn_http_server};
use super::{AuthorizedHttpClient, http_client};

const SECRET_TOKEN: &str = "oauth-http-unit-token-99887766";
const IO_TIMEOUT: Duration = Duration::from_secs(5);

async fn next_item<S: Stream + Unpin>(stream: &mut S) -> Option<S::Item> {
    tokio::time::timeout(
        IO_TIMEOUT,
        std::future::poll_fn(|cx| Pin::new(&mut *stream).poll_next(cx)),
    )
    .await
    .expect("SSE stream item did not arrive in time")
}

fn http_response(status: &str, content_type: Option<&str>, body: &str) -> String {
    let ct = content_type.map_or_else(String::new, |v| format!("Content-Type: {v}\r\n"));
    format!(
        "HTTP/1.1 {status}\r\n{ct}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

async fn build_auth_client() -> (AuthorizedHttpClient, Arc<()>) {
    let (redactor, lease) = redactor_with_oauth(SECRET_TOKEN).await;
    let installed = InstalledCredentials::default();
    installed.install_for_test(
        SECRET_TOKEN,
        Some(Duration::from_secs(60)),
        Arc::clone(&lease),
    );
    (
        AuthorizedHttpClient {
            http: http_client(),
            installed,
            redactor,
        },
        lease,
    )
}

#[tokio::test]
async fn http_client_redirect_policy_allows_same_origin_307_and_stops_others() {
    let (other_base, other_task) = spawn_http_server(|_| http_response("200 OK", None, "other"));
    let other_url = other_base.clone();
    let (base, main_task) = spawn_http_server(move |req| {
        let path = req
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .unwrap_or("/");
        match path {
            "/same-307" => "HTTP/1.1 307 Temporary Redirect\r\nLocation: /dest\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into(),
            "/dest" => http_response("200 OK", None, "ok"),
            "/cross-307" => format!("HTTP/1.1 307 Temporary Redirect\r\nLocation: {other_url}/x\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
            "/302" => "HTTP/1.1 302 Found\r\nLocation: /dest\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into(),
            "/loop" => "HTTP/1.1 307 Temporary Redirect\r\nLocation: /loop\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into(),
            _ => http_response("404 Not Found", None, ""),
        }
    });

    let client = http_client();
    let same = tokio::time::timeout(IO_TIMEOUT, client.get(format!("{base}/same-307")).send())
        .await
        .expect("same timeout")
        .expect("same");
    assert_eq!(same.status(), reqwest::StatusCode::OK);
    let cross = tokio::time::timeout(IO_TIMEOUT, client.get(format!("{base}/cross-307")).send())
        .await
        .expect("cross timeout")
        .expect("cross");
    assert_eq!(cross.status(), reqwest::StatusCode::TEMPORARY_REDIRECT);
    let r302 = tokio::time::timeout(IO_TIMEOUT, client.get(format!("{base}/302")).send())
        .await
        .expect("302 timeout")
        .expect("302");
    assert_eq!(r302.status(), reqwest::StatusCode::FOUND);
    assert!(
        tokio::time::timeout(IO_TIMEOUT, client.get(format!("{base}/loop")).send())
            .await
            .expect("loop timeout")
            .is_err()
    );

    main_task.abort();
    other_task.abort();
}

#[tokio::test]
async fn authorized_http_client_protects_errors() {
    let (auth_client, _lease) = build_auth_client().await;

    let err_auth = auth_client.protect_http_error(StreamableHttpError::AuthRequired(
        AuthRequiredError::new(format!("Bearer {SECRET_TOKEN}")),
    ));
    assert!(!format!("{err_auth:?}").contains(SECRET_TOKEN));

    let err_scope = auth_client.protect_http_error(StreamableHttpError::InsufficientScope(
        InsufficientScopeError::new(
            format!("Bearer {SECRET_TOKEN}"),
            Some(format!("scope-{SECRET_TOKEN}")),
        ),
    ));
    assert!(!format!("{err_scope:?}").contains(SECRET_TOKEN));

    let err_401 = auth_client.protect_http_error(StreamableHttpError::UnexpectedServerResponse(
        format!("HTTP 401 Unauthorized: secret {SECRET_TOKEN}").into(),
    ));
    assert_eq!(
        format!("{err_401}"),
        "unexpected server response: HTTP 401 Unauthorized"
    );

    let err_500 = auth_client.protect_http_error(StreamableHttpError::UnexpectedServerResponse(
        format!("HTTP 500 Internal: {SECRET_TOKEN}").into(),
    ));
    assert!(!format!("{err_500}").contains(SECRET_TOKEN));
}

fn spawn_mcp_bearer_server(
    seen_auth: Arc<Mutex<Vec<String>>>,
) -> (String, tokio::task::JoinHandle<()>) {
    spawn_http_server(move |req| {
        if let Some(auth) = req
            .lines()
            .find(|l| l.to_ascii_lowercase().starts_with("authorization:"))
        {
            seen_auth.lock().unwrap().push(auth.to_string());
        }
        let first = req.lines().next().unwrap_or("");
        if first.starts_with("POST /sse") {
            http_response("200 OK", Some("text/event-stream"), "data: hello\n\n")
        } else if first.starts_with("POST /json") {
            http_response("202 Accepted", None, "")
        } else if first.starts_with("DELETE ") {
            http_response("200 OK", None, "")
        } else if first.starts_with("GET ") {
            http_response("200 OK", Some("text/event-stream"), "data: ping\n\n")
        } else {
            http_response("404 Not Found", None, "")
        }
    })
}

async fn timed<T>(fut: impl Future<Output = T>, label: &str) -> T {
    tokio::time::timeout(IO_TIMEOUT, fut)
        .await
        .unwrap_or_else(|_| panic!("{label} timed out"))
}

#[tokio::test]
async fn authorized_http_client_posts_json_and_sse_with_bearer() {
    let (auth_client, _lease) = build_auth_client().await;
    let seen_auth = Arc::new(Mutex::new(Vec::<String>::new()));
    let (base, srv_task) = spawn_mcp_bearer_server(Arc::clone(&seen_auth));
    let msg = ClientJsonRpcMessage::notification(ClientNotification::InitializedNotification(
        InitializedNotification::default(),
    ));

    let json_reply = timed(
        auth_client.post_message(
            Arc::from(format!("{base}/json")),
            msg.clone(),
            None,
            None,
            HashMap::new(),
        ),
        "post json",
    )
    .await
    .expect("post json");
    assert!(matches!(json_reply, StreamableHttpPostResponse::Accepted));

    let sse_reply = timed(
        auth_client.post_message(
            Arc::from(format!("{base}/sse")),
            msg,
            None,
            None,
            HashMap::new(),
        ),
        "post sse",
    )
    .await
    .expect("post sse");
    if let StreamableHttpPostResponse::Sse(mut stream, _) = sse_reply {
        let evt = next_item(&mut stream)
            .await
            .expect("post SSE item")
            .expect("valid post SSE event");
        assert_eq!(evt.data.as_deref(), Some("hello"));
    } else {
        panic!("expected SSE response");
    }

    let headers = seen_auth.lock().unwrap().clone();
    assert_eq!(headers.len(), 2);
    assert!(headers.iter().all(|h| h.contains(SECRET_TOKEN)));
    srv_task.abort();
}

#[tokio::test]
async fn authorized_http_client_deletes_and_reads_sse_streams_with_bearer() {
    let (auth_client, _lease) = build_auth_client().await;
    let seen_auth = Arc::new(Mutex::new(Vec::<String>::new()));
    let (base, srv_task) = spawn_mcp_bearer_server(Arc::clone(&seen_auth));
    let uri: Arc<str> = Arc::from(format!("{base}/mcp"));
    let sid: Arc<str> = Arc::from("sid-1");

    timed(
        auth_client.delete_session(Arc::clone(&uri), Arc::clone(&sid), None, HashMap::new()),
        "delete",
    )
    .await
    .expect("delete");

    let mut s1 = timed(
        auth_client.get_stream(
            Arc::clone(&uri),
            Some(Arc::clone(&sid)),
            None,
            None,
            HashMap::new(),
        ),
        "stream",
    )
    .await
    .expect("stream");
    let e1 = next_item(&mut s1)
        .await
        .expect("s1 item")
        .expect("s1 valid");
    assert_eq!(e1.data.as_deref(), Some("ping"));

    let mut s2 = timed(
        auth_client.get_stream_with_max_sse_event_size(
            uri,
            Some(sid),
            None,
            None,
            HashMap::new(),
            4096,
        ),
        "bounded stream",
    )
    .await
    .expect("bounded");
    let e2 = next_item(&mut s2)
        .await
        .expect("s2 item")
        .expect("s2 valid");
    assert_eq!(e2.data.as_deref(), Some("ping"));

    let headers = seen_auth.lock().unwrap().clone();
    assert_eq!(headers.len(), 3);
    assert!(headers.iter().all(|h| h.contains(SECRET_TOKEN)));
    srv_task.abort();
}
