//! Which names can be registered, called and seen by a script.

use super::*;

#[tokio::test]
async fn malformed_custom_invocation_names_never_reach_execution_or_node_events() {
    let fixture = Arc::new(FixtureExecutor::default());
    let run = Run::new(
        plan(1),
        registry(&fixture, &["ok"]),
        Arc::default(),
        RunnerConfig::default(),
    );

    let (outcome, ()) = run
        .drive(async |client| {
            for (id, name) in [(74, "bad/name"), (75, "9leadingDigit"), (76, "écho")] {
                let request = HostCall::external_custom(
                    fixture_id(id),
                    CustomNodeRequest {
                        name: name.into(),
                        payload: json!("invalid"),
                    },
                    1,
                    None,
                    client.replies.clone(),
                );
                if let Ok(request) = request {
                    client
                        .events
                        .send(ScriptEvent::Call(request))
                        .expect("submit");
                    let answer = client.reply(id).await;
                    assert!(!answer.ok, "{name}: {:?}", answer.value);
                    assert!(answer.value["kind"].is_string());
                    assert!(answer.value["message"].is_string());
                }
            }
            assert!(run.node_frames().is_empty());
            assert!(fixture.seen().is_empty());
            client.custom(77, ("ok", 1), json!("valid control"), None);
            assert_eq!(
                client.reply(77).await.value,
                json!({"echo": "valid control"})
            );
            client.finish();
        })
        .await;

    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(run.node_frames().len(), 2);
    assert_eq!(fixture.seen(), [("ok".into(), json!("valid control"))]);
}

#[tokio::test]
async fn an_unregistered_custom_name_cannot_dispatch_to_the_built_in_executor() {
    let fixture = Arc::new(FixtureExecutor::default());
    let bare_sentinel = Arc::new(FixtureExecutor::default());
    let prefixed_sentinel = Arc::new(FixtureExecutor::default());
    let mut registry = registry(&fixture, &[]);
    registry.register("unknown", bare_sentinel.clone());
    registry.register("custom/unknown", prefixed_sentinel.clone());
    let run = Run::new(plan(1), registry, Arc::default(), RunnerConfig::default());
    let (outcome, reply) = run
        .drive(async |client| {
            client.custom(34, ("unknown", 1), json!(null), None);
            let reply = client.reply(34).await;
            client.finish();
            reply
        })
        .await;
    assert!(outcome.ok, "{outcome:?}");
    typed_rejection(&reply, "custom/unknown#1", "no_executor_registered");
    assert_eq!(reply.value["node_kind"], "custom/unknown");
    assert!(matches!(
        run.sink.snapshot().last().map(|event| &event.event),
        Some(Event::RunFinished { failed_nodes, .. }) if failed_nodes == &["custom/unknown#1"]
    ));
    assert!(fixture.seen().is_empty());
    assert!(bare_sentinel.seen().is_empty());
    assert!(prefixed_sentinel.seen().is_empty());
}

#[test]
fn custom_registration_accepts_ascii_names_and_refuses_reserved_invalid_and_duplicate_names() {
    let fixture = Arc::new(FixtureExecutor::default());
    let mut registry = registry(&fixture, &["Alpha_1-next"]);
    for name in [
        "Alpha_1-next",
        "agent",
        "cmd",
        "shell",
        "worktree",
        "merge",
        "",
        "1alpha",
        "x/y",
        "with space",
        "Écho",
    ] {
        assert!(
            registry.register_custom(name, fixture.clone()).is_err(),
            "{name:?}"
        );
    }
    let request = NodeRequest::Custom(CustomNodeRequest {
        name: "Alpha_1-next".into(),
        payload: json!([1, "two"]),
    });
    assert_eq!(
        serde_json::to_value(request).expect("map-shaped tagged request"),
        json!({"kind": "custom", "name": "Alpha_1-next", "payload": [1, "two"]})
    );
}

#[tokio::test]
async fn a_duplicate_custom_registration_preserves_the_original_executor() {
    let original = Arc::new(FixtureExecutor {
        custom_tag: Some("original"),
        ..FixtureExecutor::default()
    });
    let replacement = Arc::new(FixtureExecutor {
        custom_tag: Some("replacement"),
        ..FixtureExecutor::default()
    });
    let mut registry = registry(&original, &["ok"]);
    assert!(registry.register_custom("ok", replacement.clone()).is_err());

    let run = Run::new(plan(1), registry, Arc::default(), RunnerConfig::default());
    let (outcome, reply) = run
        .drive(async |client| {
            client.custom(39, ("ok", 1), json!("still registered"), None);
            let reply = client.reply(39).await;
            client.finish();
            reply
        })
        .await;

    assert!(outcome.ok && reply.ok, "{outcome:?}, {reply:?}");
    assert_eq!(
        reply.value,
        json!({"executor": "original", "echo": "still registered"})
    );
    assert_eq!(original.seen(), [("ok".into(), json!("still registered"))]);
    assert!(replacement.seen().is_empty());
}

#[test]
fn custom_host_call_rejects_zero_sequence_and_timeout() {
    let (replies, mut received) = mpsc::unbounded_channel();
    for (seq, timeout) in [(0, None), (1, Some(Duration::ZERO))] {
        let refused = HostCall::external_custom(
            fixture_id(35),
            CustomNodeRequest {
                name: "ok".into(),
                payload: json!(null),
            },
            seq,
            timeout,
            replies.clone(),
        );
        assert!(refused.is_err(), "seq={seq}, timeout={timeout:?}");
    }
    assert!(matches!(
        received.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn runner_exposes_only_declared_javascript_bindings_with_a_registered_custom_executor() {
    let temp = tempfile::tempdir().expect("pipeline directory");
    let path = temp.path().join("pipeline.js");
    let vm = load_binding_fixture(&path);
    let spec = vm.plan(BTreeMap::new()).expect("evaluate pipeline plan");
    let fixture = Arc::new(FixtureExecutor::default());
    let run = Run::new(
        spec,
        registry(&fixture, &["rustOnly"]),
        Arc::default(),
        RunnerConfig::default(),
    );

    let outcome = tokio::time::timeout(BOUND, run.runner.run(&vm, run.inputs.clone()))
        .await
        .expect("VM run finishes");

    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(
        outcome.output,
        Some(json!({
            "builtIn": "built-in",
            "bindings": ["undefined", "undefined", "undefined"],
            "unknown": [true, true, true, true],
        }))
    );
    assert_eq!(fixture.seen(), [("fixture".into(), json!(["from VM"]))]);
    let frames = run.node_frames();
    let [started, finished] = frames.as_slice() else {
        panic!("expected one command lifecycle: {frames:?}");
    };
    assert_eq!(started["node_id"], "custom/overlap#1");
    assert_eq!(started["node_kind"], "cmd");
    assert_eq!(finished["node_id"], "custom/overlap#1");
    assert_eq!(finished["ok"], true);
}

fn load_binding_fixture(path: &Path) -> ScriptVm {
    let spec = plan(1);
    let body = r#"
        export async function run(ctx) {
            const builtIn = await ctx.cmd["custom/overlap"](["from VM"]);
            const missing = async (kind, invoke) => {
                try {
                    await invoke();
                    return false;
                } catch (error) {
                    return error instanceof TypeError && error.message.includes("unknown " + kind);
                }
            };
            return {
                builtIn: builtIn.stdout,
                bindings: [
                    typeof ctx.custom, typeof ctx.rustOnly, typeof ctx["custom/rustOnly"],
                ],
                unknown: [
                    await missing("agent", () => ctx.agent.rustOnly("fixture")),
                    await missing("agent", () => ctx.agent["custom/rustOnly"]("fixture")),
                    await missing("cmd", () => ctx.cmd.rustOnly([])),
                    await missing("cmd", () => ctx.cmd["custom/rustOnly"]([])),
                ],
            };
        }
    "#;
    std::fs::write(
        path,
        format!("export function plan() {{ return {spec}; }}\n{body}"),
    )
    .expect("write pipeline");
    ScriptVm::load(path, &ScriptLimits::default()).expect("load pipeline")
}
