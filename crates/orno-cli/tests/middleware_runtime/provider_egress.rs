//! What reaches the provider, and where it is sent.

use super::*;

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
