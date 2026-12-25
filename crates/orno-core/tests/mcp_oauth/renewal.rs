//! Tokens renewed while the client runs.

use super::*;

struct GatedProvider {
    endpoint: String,
    waiting: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
    finished: JoinHandle<bool>,
}

impl GatedProvider {
    async fn start(expires_in: u64) -> Self {
        let server = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind provider");
        let endpoint = format!(
            "http://{}/token",
            server.local_addr().expect("provider address")
        );
        let (received, waiting) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let finished = tokio::spawn(async move {
            let mut initial = accept_exchange(&server).await;
            send_token(&mut initial, "tok-1", expires_in).await;
            let mut renewal = accept_exchange(&server).await;
            received.send(()).expect("test is waiting for renewal");
            let mut byte = [0];
            tokio::select! {
                result = renewal.read(&mut byte) => {
                    assert_eq!(result.expect("read renewal connection"), 0, "client closes socket");
                    false
                },
                Ok(()) = released => {
                    send_token(&mut renewal, "tok-2", expires_in).await;
                    true
                },
                else => false,
            }
        });
        Self {
            endpoint,
            waiting,
            release,
            finished,
        }
    }
}

async fn accept_exchange(server: &TcpListener) -> TcpStream {
    let (socket, _) = server.accept().await.expect("accept exchange");
    let mut request = BufReader::new(socket);
    let mut line = String::new();
    request.read_line(&mut line).await.expect("request line");
    assert!(line.starts_with("POST /token HTTP/1.1"));
    let mut length = None;
    loop {
        line.clear();
        assert_ne!(
            request.read_line(&mut line).await.expect("request header"),
            0
        );
        if line == "\r\n" {
            break;
        }
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            length = Some(value.trim().parse().expect("body length"));
        }
    }
    let mut body = vec![0; length.expect("content length header")];
    request.read_exact(&mut body).await.expect("request body");
    assert!(String::from_utf8_lossy(&body).contains("grant_type=client_credentials"));
    request.into_inner()
}

async fn send_token(socket: &mut TcpStream, token: &str, expires_in: u64) {
    let body = json!({"access_token": token, "token_type": "Bearer", "expires_in": expires_in});
    let body = body.to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len(),
    );
    socket
        .write_all(response.as_bytes())
        .await
        .expect("token reply");
    socket.shutdown().await.expect("close token response");
}

#[tokio::test]
async fn short_lived_token_is_renewed_before_it_expires() {
    let lifetime_secs = 3;
    let fake = Fake::start(Verify::Secret(SECRET), lifetime_secs).await;
    let mcp = client(fake.url(), secret_auth(SECRET));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(lifetime_secs);
    mcp.initialize().await.expect("handshake succeeds");

    tokio::time::timeout_at(deadline, async {
        fake.wait_for_renewal().await;
        loop {
            mcp.call_tool("echo", json!({}))
                .await
                .expect("call succeeds");
            let auth = fake.authorizations("tools/call");
            if auth.last().and_then(Option::as_deref) == Some("Bearer tok-2") {
                assert!(tokio::time::Instant::now() < deadline);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a successful call uses the replacement before the original token expires");
    mcp.shutdown().await.expect("shutdown");

    assert!(fake.token_requests() >= 2);
}

#[tokio::test]
async fn reissued_bearer_refreshes_expiry_without_consuming_history_slots() {
    let fake = Fake::with_renewal(Verify::Secret(SECRET), 5, |_| {
        ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "tok-1",
            "token_type": "Bearer",
            "expires_in": 5,
        }))
    })
    .await;
    let (trace, dispatch) = capture_traces(tracing::Level::DEBUG);
    let _capture = tracing::dispatcher::set_default(&dispatch);
    let redactor = Arc::new(Redactor::default());
    let mcp = client(fake.url(), secret_auth(SECRET)).with_redactor(Arc::clone(&redactor));
    mcp.initialize().await.expect("handshake succeeds");
    let mut history = DeltaRedactor::new(redactor);
    let mut output = history.push("seen tok-");

    for renewals in 1..=65 {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(3)).await;
        tokio::time::resume();
        tokio::time::timeout(WAIT, async {
            loop {
                let logs = std::fs::read_to_string(trace.path()).expect("trace output");
                assert!(!logs.contains("capacity exhausted"), "reissue refused");
                if logs.matches("oauth token renewed").count() >= renewals {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("same bearer is renewed each time");
    }
    mcp.call_tool("echo", json!({}))
        .await
        .expect("the reissued bearer is still valid past its original expiry");
    output.push_str(&history.push("1 here"));
    output.push_str(&history.finish());
    assert_eq!(output, "seen *** here");
    mcp.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn startup_reclaims_slots_retired_by_prior_clients() {
    let fake = Fake::start(Verify::Secret(SECRET), 3600).await;
    let redactor = Arc::new(Redactor::default());
    for _ in 0..65 {
        let mcp = client(fake.url(), secret_auth(SECRET)).with_redactor(Arc::clone(&redactor));
        mcp.initialize()
            .await
            .expect("shared redactor can register the next token");
        mcp.shutdown().await.expect("shutdown");
    }
    assert_eq!(fake.token_requests(), 65);
    assert_eq!(redactor.redact("tok-65"), "***");
}

struct RenewalGate {
    registrations: AtomicUsize,
    entered: Mutex<Option<oneshot::Sender<()>>>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for RenewalGate {
    type Writer = &'a Self;

    fn make_writer(&'a self) -> Self::Writer {
        self
    }
}

impl std::io::Write for &RenewalGate {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if String::from_utf8_lossy(bytes).contains("registering oauth access token")
            && self.registrations.fetch_add(1, Ordering::Relaxed) == 1
        {
            self.entered
                .lock()
                .expect("lock")
                .take()
                .expect("gate armed")
                .send(())
                .expect("test waiting");
            self.release
                .lock()
                .expect("lock")
                .recv_timeout(WAIT)
                .expect("test releases renewal");
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn startup_timeout_joins_in_flight_renewal_before_returning() {
    let fake = Fake::start(Verify::Secret(SECRET), 1).await;
    Mock::given(method("POST"))
        .and(path("/mcp"))
        .and(|req: &Request| {
            serde_json::from_slice::<Value>(&req.body).expect("MCP request")["method"]
                == "tools/list"
        })
        .respond_with(ResponseTemplate::new(500).set_delay(Duration::from_secs(60)))
        .with_priority(1)
        .mount(&fake.server)
        .await;
    let (entered, waiting) = oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let dispatch = scoped_dispatch(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(RenewalGate {
                registrations: AtomicUsize::new(0),
                entered: Mutex::new(Some(entered)),
                release: Mutex::new(released),
            })
            .finish(),
    );
    let mcp = client(fake.url(), secret_auth(SECRET));
    let startup = mcp.initialize().with_subscriber(dispatch);
    tokio::pin!(startup);
    tokio::select! {
        result = &mut startup => panic!("startup finished before renewal: {result:?}"),
        result = tokio::time::timeout(WAIT, waiting) => {
            result.expect("renewal reaches registration").expect("driver is waiting");
        },
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(11)).await;
    tokio::time::resume();
    let early = tokio::time::timeout(Duration::from_millis(100), &mut startup).await;
    release.send(()).expect("renewal still at the gate");
    assert!(
        early.is_err(),
        "startup returned before its renewal driver exited"
    );
    let error = startup.await.expect_err("startup timed out");
    assert!(chain(&error).contains("startup_timeout_secs"));
}

#[tokio::test]
async fn pending_token_exchange_does_not_delay_mcp_calls() {
    let provider = GatedProvider::start(20).await;
    let fake =
        Fake::with_endpoint(Verify::Secret(SECRET), 20, |r| r, Some(&provider.endpoint)).await;
    let mcp = client(fake.url(), secret_auth(SECRET));
    mcp.initialize().await.expect("handshake succeeds");
    tokio::time::timeout(WAIT + WAIT, provider.waiting)
        .await
        .expect("provider receives renewal before its deadline")
        .expect("provider holds exchange open");

    let call = tokio::time::timeout(Duration::from_secs(1), mcp.call_tool("echo", json!({}))).await;
    let auth = fake.authorizations("tools/call");
    provider.release.send(()).expect("exchange still pending");
    assert!(
        tokio::time::timeout(WAIT, provider.finished)
            .await
            .expect("provider finishes")
            .expect("provider task")
    );

    let reply = call
        .expect("MCP receives SSE before token exchange is released")
        .expect("the installed token is still valid");
    assert_eq!(reply.content, "ok");
    assert_eq!(auth, [Some("Bearer tok-1".to_string())]);
    mcp.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn configured_mcp_timeout_applies_during_pending_token_exchange() {
    let provider = GatedProvider::start(20).await;
    let fake =
        Fake::with_endpoint(Verify::Secret(SECRET), 20, |r| r, Some(&provider.endpoint)).await;
    let mcp = client(fake.url(), secret_auth(SECRET))
        .with_call_timeout(Some(Duration::from_secs(1)))
        .expect("configure tool timeout");
    mcp.initialize().await.expect("handshake succeeds");
    tokio::time::timeout(WAIT + WAIT, provider.waiting)
        .await
        .expect("provider receives renewal")
        .expect("provider holds exchange open");

    let error = tokio::time::timeout(WAIT, mcp.call_tool("echo", json!({"hold": true})))
        .await
        .expect("configured timeout bounds the MCP call")
        .expect_err("tool response remains pending");
    let auth = fake.authorizations("tools/call");
    provider.release.send(()).expect("exchange still pending");
    assert!(
        tokio::time::timeout(WAIT, provider.finished)
            .await
            .expect("provider finishes")
            .expect("provider task")
    );

    assert!(
        matches!(error, McpError::CallTimedOut { after_secs: 1, .. }),
        "{error}"
    );
    assert_eq!(auth, [Some("Bearer tok-1".to_string())]);
    mcp.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn transport_cannot_use_a_token_while_its_redaction_registration_is_pending() {
    let fake = Fake::start(Verify::Secret(SECRET), 20).await;
    let redactor = Arc::new(Redactor::default());
    let (trace, subscriber) = capture_traces(tracing::Level::DEBUG);
    let mcp = client(fake.url(), secret_auth(SECRET)).with_redactor(Arc::clone(&redactor));
    mcp.initialize()
        .with_subscriber(subscriber)
        .await
        .expect("handshake succeeds");

    let registration_attempts = || {
        std::fs::read_to_string(trace.path())
            .expect("trace output")
            .matches("registering oauth access token")
            .count()
    };
    let initial_attempts = registration_attempts();
    let (ready, snapshot_held) = oneshot::channel();
    let (release, wait_for_release) = std::sync::mpsc::channel();
    let snapshot = std::thread::spawn({
        let redactor = Arc::clone(&redactor);
        move || {
            redactor.with_snapshot(|_| {
                ready.send(()).expect("snapshot reader is waiting");
                let _ = wait_for_release.recv();
            });
        }
    });
    tokio::time::timeout(WAIT, snapshot_held)
        .await
        .expect("redactor reader starts")
        .expect("snapshot acquired");
    fake.wait_for_renewal().await;
    let probes = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let registering = registration_attempts() > initial_attempts;
            mcp.call_tool("echo", json!({}))
                .await
                .expect("probe succeeds");
            let auth = fake.authorizations("tools/call");
            assert_eq!(
                auth.last().and_then(Option::as_deref),
                Some("Bearer tok-1"),
                "MCP must not send an unregistered replacement"
            );
            if registering {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    release.send(()).expect("snapshot reader is alive");
    snapshot.join().expect("snapshot reader released");
    probes.expect("a probe succeeds after renewal reaches the held registration lock");
    tokio::time::timeout(WAIT, wait_for_registered_token(&redactor, &mcp, &fake))
        .await
        .expect("registered replacement becomes available");
    mcp.shutdown().await.expect("shutdown");
}

async fn wait_for_registered_token(redactor: &Redactor, mcp: &RmcpClient, fake: &Fake) {
    while redactor.redact("tok-2") != "***" {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    loop {
        mcp.call_tool("echo", json!({}))
            .await
            .expect("call succeeds");
        if fake
            .authorizations("tools/call")
            .last()
            .and_then(Option::as_deref)
            == Some("Bearer tok-2")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn shutdown_cancels_a_pending_renewal_without_registering_its_late_reply() {
    let provider = GatedProvider::start(20).await;
    let fake =
        Fake::with_endpoint(Verify::Secret(SECRET), 20, |r| r, Some(&provider.endpoint)).await;
    let redactor = Arc::new(Redactor::default());
    let mcp = client(fake.url(), secret_auth(SECRET)).with_redactor(Arc::clone(&redactor));
    mcp.initialize().await.expect("handshake succeeds");
    tokio::time::timeout(WAIT + WAIT, provider.waiting)
        .await
        .expect("provider receives renewal")
        .expect("provider holds exchange open");

    tokio::time::timeout(WAIT, mcp.shutdown())
        .await
        .expect("shutdown does not wait for the provider")
        .expect("shutdown succeeds");
    let mut finished = provider.finished;
    let closed = tokio::time::timeout(Duration::from_secs(1), &mut finished).await;
    if closed.is_err() {
        provider.release.send(()).expect("exchange still pending");
        tokio::time::timeout(WAIT, finished)
            .await
            .expect("provider finishes")
            .expect("provider task");
    }
    assert!(
        !closed
            .expect("shutdown closes the pending exchange socket")
            .expect("provider task")
    );
    assert_eq!(
        redactor.redact("tok-2"),
        "tok-2",
        "a late reply must not cause redaction registration after shutdown"
    );
}

#[tokio::test]
async fn renewal_does_not_publish_when_redaction_capacity_is_full() {
    let provider = GatedProvider::start(120).await;
    let fake =
        Fake::with_endpoint(Verify::Secret(SECRET), 20, |r| r, Some(&provider.endpoint)).await;
    let serial = AtomicUsize::new(0);
    let holders = Fake::with_renewal(Verify::Secret(SECRET), 3600, move |_| {
        let index = serial.fetch_add(1, Ordering::Relaxed);
        ResponseTemplate::new(200).set_body_json(json!({
            "access_token": format!("retained-holder-{index:06}"),
            "token_type": "Bearer",
            "expires_in": 3600,
        }))
    })
    .await;
    let (trace, subscriber) = capture_traces(tracing::Level::WARN);
    let _capture = tracing::dispatcher::set_default(&subscriber);
    let redactor = Arc::new(Redactor::default());
    let mcp = client(fake.url(), secret_auth(SECRET)).with_redactor(Arc::clone(&redactor));
    mcp.initialize().await.expect("handshake succeeds");
    let (live, refused) = fill_capacity(&holders, &redactor).await;

    // Trigger renewal while the installed token is still usable.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(55)).await;
    tokio::time::resume();
    tokio::time::timeout(WAIT + WAIT, provider.waiting)
        .await
        .expect("provider receives renewal")
        .expect("provider holds exchange open");
    provider.release.send(()).expect("exchange still pending");
    assert!(
        tokio::time::timeout(WAIT, provider.finished)
            .await
            .expect("provider finishes")
            .expect("provider task")
    );
    let warning = tokio::time::timeout(
        Duration::from_secs(1),
        find_trace_line(&trace, |line| {
            line.contains("renewal") && line.contains("capacity")
        }),
    )
    .await;
    mcp.call_tool("echo", json!({}))
        .await
        .expect("installed credential still works");
    assert_eq!(
        fake.authorizations("tools/call"),
        [Some("Bearer tok-1".to_string())],
        "MCP must not send the replacement when registration has failed"
    );
    assert!(
        refused,
        "active holders fill a finite registration capacity"
    );
    warning.expect("renewal reports capacity refusal before the call");
    assert_eq!(redactor.redact("tok-1 and tok-2"), "*** and tok-2");
    mcp.shutdown().await.expect("shutdown");
    for holder in live {
        holder.shutdown().await.expect("holder shuts down");
    }
}

async fn fill_capacity(holders: &Fake, redactor: &Arc<Redactor>) -> (Vec<RmcpClient>, bool) {
    let mut live = Vec::new();
    let mut refused = false;
    for _ in 0..=256 {
        let holder = client(holders.url(), secret_auth(SECRET)).with_redactor(Arc::clone(redactor));
        match holder.initialize().await {
            Ok(_) => live.push(holder),
            Err(error) => {
                assert!(chain(&error).contains("capacity"), "{error}");
                refused = true;
                break;
            },
        }
    }
    (live, refused)
}

#[rstest]
#[case::provider_error(false)]
#[case::provider_timeout(true)]
#[tokio::test]
async fn renewal_warning_does_not_leak_credentials_or_an_unbounded_provider_reply(
    #[case] timeout: bool,
) {
    let description = format!("rejected {SECRET} and tok-1 {}", "X".repeat(16_384));
    let fake = Fake::with_renewal(Verify::Secret(SECRET), 3, move |response| {
        if timeout {
            response.set_delay(Duration::from_secs(4))
        } else {
            ResponseTemplate::new(400).set_body_json(json!({
                "error": "invalid_client",
                "error_description": description,
            }))
        }
    })
    .await;
    let (trace, subscriber) = capture_traces(tracing::Level::WARN);
    let _capture = tracing::dispatcher::set_default(&subscriber);

    let redactor = Arc::new(Redactor::new(&BTreeMap::from([(
        "test_client_secret".to_string(),
        SECRET.to_string(),
    )])));
    let mcp = client(fake.url(), secret_auth(SECRET)).with_redactor(redactor);
    mcp.initialize().await.expect("handshake succeeds");
    fake.wait_for_renewal().await;
    if timeout {
        // Wiremock uses a separate clock, so its reply is still pending.
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(60)).await;
        tokio::time::resume();
    }
    let warning = tokio::time::timeout(
        Duration::from_millis(750),
        find_trace_line(&trace, |line| line.contains("renewal")),
    )
    .await
    .expect("a failed renewal emits a warning");
    mcp.shutdown().await.expect("shutdown");
    assert!(warning.contains("WARN"));
    assert!(
        !warning.contains(SECRET),
        "client secret leaked into the warning"
    );
    assert!(
        !warning.contains("tok-1"),
        "active token leaked into the warning"
    );
    assert!(
        warning.len() < 2048,
        "warning includes an unbounded provider reply"
    );
}

#[tokio::test]
async fn jwt_renewal_signs_a_fresh_assertion() {
    let fake = Fake::start(
        Verify::Jwt {
            algorithm: Algorithm::ES256,
            public_pem: ES256_PUBLIC,
        },
        3,
    )
    .await;
    let mcp = client(fake.url(), jwt_auth(JwtAlgorithm::Es256, ES256_PRIVATE));
    mcp.initialize().await.expect("handshake succeeds");
    tokio::time::timeout(WAIT, async {
        while fake.seen.lock().expect("lock").jtis.len() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the provider verifies a second signed assertion");
    mcp.shutdown().await.expect("shutdown");

    let seen = fake.seen.lock().expect("lock");
    assert!(
        seen.jtis.len() >= 2,
        "renewal exchanged again: {:?}",
        seen.jtis
    );
    assert_ne!(
        seen.jtis[0], seen.jtis[1],
        "a replayed jti would be rejected"
    );
}

#[tokio::test]
async fn renewal_stops_when_the_server_is_shut_down() {
    let fake = Fake::start(Verify::Secret(SECRET), 3).await;
    let mcp = client(fake.url(), secret_auth(SECRET));
    mcp.initialize().await.expect("handshake succeeds");
    mcp.shutdown().await.expect("shutdown");

    let after_shutdown = fake.token_requests();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(fake.token_requests(), after_shutdown);
}
