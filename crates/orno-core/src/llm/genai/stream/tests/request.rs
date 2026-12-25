//! A stream sends the same request as a complete call.

use super::*;

const ENDPOINT_HEADER: (&str, &str) = ("x-orno-team", "qa");

fn sampling(req: &mut LlmRequest) {
    req.max_tokens = Some(512);
    req.temperature = Some(0.25);
}

fn high_effort(req: &mut LlmRequest) {
    req.effort = Some(Effort::High);
}

async fn mount_effort_probe(server: &MockServer) {
    let model = json!({
        "id": MODEL,
        "capabilities": {
            "effort": {"high": {"supported": true}, "max": {"supported": true}},
            "thinking": {"types": {"adaptive": {"supported": true}, "disabled": {"supported": true}}},
        },
    });
    Mock::given(method("GET"))
        .and(path(format!("/v1/models/{MODEL}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(model))
        .mount(server)
        .await;
}

fn configured(server: &MockServer, configure: fn(&mut LlmRequest)) -> LlmRequest {
    let mut req = request(server);
    configure(&mut req);
    req.endpoint = Some(Arc::new(EndpointOverride {
        base_url: Some(format!("{}/v1", server.uri())),
        headers: BTreeMap::from([(ENDPOINT_HEADER.0.into(), ENDPOINT_HEADER.1.into())]),
    }));
    req
}

#[rstest]
#[case::sampling(sampling, vec![("/max_tokens", json!(512)), ("/temperature", json!(0.25))])]
#[case::effort(high_effort, vec![("/output_config/effort", json!("high"))])]
#[case::prompt_cache_breakpoints(cached_agent, vec![
    ("/system/0/cache_control", json!({"type": "ephemeral"})),
    ("/tools/1/cache_control", json!({"type": "ephemeral"})),
    ("/cache_control", json!({"type": "ephemeral"})),
])]
#[tokio::test]
async fn stream_sends_the_request_complete_would_send(
    #[case] configure: fn(&mut LlmRequest),
    #[case] markers: Vec<(&str, Value)>,
) {
    let complete_server = MockServer::start().await;
    mount_effort_probe(&complete_server).await;
    Mock::given(method("POST"))
        .and(path(ANTHROPIC_ROUTE))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
            "content": [{"type": "text", "text": "Hello"}], "stop_reason": "end_turn",
            "usage": {"input_tokens": 4, "output_tokens": 2},
        })))
        .expect(1)
        .mount(&complete_server)
        .await;
    let stream_server = MockServer::start().await;
    mount_effort_probe(&stream_server).await;
    mount_stream(&stream_server, hello_stream(), 1).await;

    transport()
        .complete(configured(&complete_server, configure))
        .await
        .expect("the mock answers");
    transport()
        .stream(
            configured(&stream_server, configure),
            &RecordingObserver::default(),
        )
        .await
        .expect("the mock streams a full message");

    let completed = completion_request(&complete_server).await;
    let streamed = completion_request(&stream_server).await;
    let complete_body = body_without_stream(&completed);
    for (pointer, expected) in &markers {
        assert_eq!(
            complete_body.pointer(pointer),
            Some(expected),
            "{pointer} in {complete_body}"
        );
    }
    assert_eq!(body_without_stream(&streamed), complete_body);
    for sent in [&completed, &streamed] {
        let header = sent
            .headers
            .get(ENDPOINT_HEADER.0)
            .map(|value| value.to_str().unwrap());
        assert_eq!(header, Some(ENDPOINT_HEADER.1), "{}", sent.url);
    }
}
