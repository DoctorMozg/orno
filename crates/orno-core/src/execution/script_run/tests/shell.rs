//! Command calls: exit codes, timeouts and what reaches the executor.

use super::*;

#[tokio::test]
async fn a_failing_command_resolves_with_its_exit_code() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "const r = await ctx.cmd.fail(); return r;",
    );

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(done.outcome.failed_nodes, ["fail#1"]);
    let output = done.outcome.output.clone().expect("output");
    assert_eq!(output["ok"], false);
    assert_eq!(output["exit_code"], 3);
    assert_eq!(output["stderr"], "oops\n");
    insta::assert_yaml_snapshot!(with_redacted_orno_version(&done.events));
}

#[tokio::test]
async fn registry_command_refuses_an_executor_without_typed_shell_support() {
    let shell = Arc::new(GenericOnlyShell::default());
    let s = script(
        &spec_json(&budget(1, 30)),
        "try { await ctx.cmd.echo(); return 'resolved'; }
         catch (error) { return error.kind; }",
    );

    let done = run_script_with(
        &s,
        FakeTransport::echo(),
        1,
        TapeSetup {
            shell_executor: Some(shell.clone()),
            ..TapeSetup::default()
        },
    )
    .await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(done.outcome.output, Some(json!("executor_error")));
    assert_eq!(done.outcome.failed_nodes, ["echo#1"]);
    assert_eq!(shell.calls.load(Ordering::Relaxed), 0);
}

#[cfg(unix)]
#[tokio::test(start_paused = true)]
async fn runner_preserves_shell_timeout_reply_and_terminal_failure() {
    use crate::test_support::shell_deadline::{SHELL_DEADLINE_FIXTURE, run_past_shell_deadline};

    let dir = TempDir::new().expect("timeout fixture");
    let limit = Duration::from_secs(1);
    let mut spec = spec_json(&budget(1, 15));
    spec["commands"]["slow"] = json!({
        "argv": ["sh", "-c", SHELL_DEADLINE_FIXTURE, "sh", dir.path()],
        "timeout_secs": limit.as_secs(),
    });
    let s = script(&spec, "return await ctx.cmd.slow();");

    let run = Box::pin(run_script(&s, FakeTransport::echo(), 1));
    let done = run_past_shell_deadline(dir.path(), limit, run).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(done.outcome.failed_nodes, ["slow#1"]);
    assert_eq!(
        done.outcome.output,
        Some(json!({
            "stdout": "partial-out\n",
            "stderr": "partial-err\n",
            "exit_code": null,
            "signal": null,
            "timed_out": true,
            "ok": false,
        }))
    );
    let terminal: Vec<_> = done
        .events
        .iter()
        .map(|envelope| &envelope["event"])
        .filter(|event| {
            matches!(
                event["type"].as_str(),
                Some("node_timed_out" | "node_finished")
            )
        })
        .collect();
    let [timeout, finished] = terminal.as_slice() else {
        panic!("expected one timeout and one terminal event: {terminal:?}");
    };
    assert_eq!(timeout["node_id"], "slow#1");
    assert_eq!(timeout["type"], "node_timed_out");
    assert_eq!(timeout["limit_secs"], 1);
    assert_eq!(finished["node_id"], "slow#1");
    assert_eq!(finished["type"], "node_finished");
    assert_eq!(finished["ok"], false);
    assert_eq!(finished["failure"]["kind"], "timed_out");
    assert_eq!(finished["failure"]["limit_secs"], 1);
    assert_eq!(finished["failure"]["stderr_tail"], "partial-err\n");
}

#[derive(Default)]
struct U20ShellProbe {
    calls: Mutex<Vec<crate::node::ShellNodeRequest>>,
}

#[async_trait::async_trait]
impl NodeExecutor for U20ShellProbe {
    async fn execute(
        &self,
        _: &str,
        _: &str,
        request: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        panic!("unexpected dispatch: {request:?}");
    }

    async fn run_shell(
        &self,
        _: &str,
        _: &str,
        request: crate::node::ShellNodeRequest,
    ) -> Result<crate::node::ShellOutput, NodeError> {
        self.calls.lock().expect("probe requests").push(request);
        Ok(crate::node::ShellOutput {
            stdout: "probe executed".into(),
            stderr: String::new(),
            exit_code: Some(0),
            signal: None,
            timed_out: false,
        })
    }
}

fn u20_shell_plan() -> Value {
    let mut plan = spec_json(&budget(1, 10));
    plan["commands"]["echo"]["env"] = json!({"ORNO_TEST_PAYLOAD":"configured"});
    plan["commands"]["echo"]["timeout_secs"] = json!(4);
    plan
}

async fn u20_external_reply(
    request: CallRequest,
    transport: Arc<FakeTransport>,
    setup: TapeSetup,
) -> ExternalReply {
    let fixture = script(&u20_shell_plan(), "return null;");
    let (run, inputs) = TestRun::new(&fixture, transport, RunnerConfig::default(), setup).await;
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    let (reply_to, mut replies) = tokio::sync::mpsc::unbounded_channel();
    let id = serde_json::from_value(json!(7)).expect("nonzero external ID");
    let call = HostCall::external(id, request, reply_to).expect("external call");
    events.send(ScriptEvent::Call(call)).expect("submit call");
    let executing = run
        .runner
        .run_with(inputs, |_| Ok(ScriptRun::external(incoming)));
    tokio::pin!(executing);
    tokio::time::timeout(Duration::from_secs(5), async {
        let reply = tokio::select! {
            outcome = &mut executing => panic!("runner exited before reply: {outcome:?}"),
            reply = replies.recv() => reply.expect("external reply"),
        };
        events
            .send(ScriptEvent::Finished(Ok(None)))
            .expect("finish callback");
        assert!(executing.await.ok);
        reply
    })
    .await
    .expect("callback settles")
}

fn u20_external_request(kind: HostKind, name: &str, payload: Value) -> CallRequest {
    CallRequest {
        kind,
        name: name.into(),
        seq: 1,
        payload,
        metadata: CallMetadata::default(),
    }
}

#[rstest::rstest]
#[case::non_object(json!([]), "payload")]
#[case::env_wrong_kind(json!({"env": []}), "env")]
#[case::env_value_wrong_kind(json!({"env": {"ORNO_TEST_PAYLOAD": 5}}), "env")]
#[case::env_key_empty(json!({"env": {"": "fixture"}}), "env")]
#[case::env_key_equals(json!({"env": {"ORNO=FIXTURE": "fixture"}}), "env")]
#[case::env_key_nul(json!({"env": {"ORNO\0FIXTURE": "fixture"}}), "env")]
#[case::stdin_wrong_kind(json!({"stdin": 5}), "stdin")]
#[case::args_wrong_kind(json!({"args": "argument"}), "args")]
#[case::args_element_wrong_kind(json!({"args": ["argument", 5]}), "args")]
#[tokio::test]
async fn u20_external_shell_rejects_malformed_payload_before_dispatch(
    #[case] payload: Value,
    #[case] option: &str,
) {
    let probe = Arc::new(U20ShellProbe::default());
    let reply = u20_external_reply(
        u20_external_request(HostKind::Cmd, "echo", payload),
        FakeTransport::echo(),
        TapeSetup {
            shell_executor: Some(probe.clone()),
            ..TapeSetup::default()
        },
    )
    .await;
    assert!(
        probe.calls.lock().expect("probe requests").is_empty(),
        "{option} reached the shell"
    );
    assert!(!reply.ok, "{reply:?}");
    assert_eq!(reply.value["kind"], "executor_error");
    assert!(reply.value.to_string().contains(option), "{reply:?}");
}

#[rstest::rstest]
#[case::omitted(json!({}), "configured", 4, None)]
#[case::null(json!({"env":null, "args":null, "stdin":null}), "configured", 4, None)]
#[case::override_values(json!({"env":{"ORNO_TEST_PAYLOAD":"override"}, "args":["arg"], "stdin":"in", "timeout_secs":2}), "override", 2, Some("in"))]
#[tokio::test]
async fn u20_external_shell_passes_default_or_explicit_options_to_the_executor(
    #[case] payload: Value,
    #[case] env: &str,
    #[case] timeout: u64,
    #[case] stdin: Option<&str>,
) {
    let probe = Arc::new(U20ShellProbe::default());
    let reply = u20_external_reply(
        u20_external_request(HostKind::Cmd, "echo", payload),
        FakeTransport::echo(),
        TapeSetup {
            shell_executor: Some(probe.clone()),
            ..TapeSetup::default()
        },
    )
    .await;
    assert!(reply.ok, "{reply:?}");
    let calls = probe.calls.lock().expect("probe requests");
    let [request] = calls.as_slice() else {
        panic!("expected one executor call, got {}", calls.len());
    };
    assert_eq!(request.env["ORNO_TEST_PAYLOAD"], env);
    assert_eq!(request.timeout, Some(Duration::from_secs(timeout)));
    assert_eq!(request.stdin.as_deref(), stdin);
    assert_eq!(
        request.args,
        if stdin.is_some() {
            &["arg"][..]
        } else {
            &[][..]
        }
    );
}

#[rstest::rstest]
#[case::zero(json!(0))]
#[case::negative(json!(-1))]
#[case::fractional(json!(0.5))]
#[case::out_of_range(json!(18_446_744_073_709_551_616.0_f64))]
#[case::string(json!("2"))]
#[case::null(json!(null))]
#[tokio::test]
async fn u20_external_run_rejects_invalid_timeout_before_dispatch(#[case] timeout: Value) {
    let transport = FakeTransport::echo();
    let probe = Arc::new(U20ShellProbe::default());
    for (kind, name) in [(HostKind::Agent, "lens"), (HostKind::Cmd, "echo")] {
        let reply = u20_external_reply(
            u20_external_request(
                kind,
                name,
                json!({"prompt":"fixture", "timeout_secs":timeout}),
            ),
            transport.clone(),
            TapeSetup {
                shell_executor: Some(probe.clone()),
                ..TapeSetup::default()
            },
        )
        .await;
        assert!(!reply.ok, "{kind:?} accepted {timeout}: {reply:?}");
        assert_eq!(reply.value["kind"], "executor_error");
        assert!(
            reply.value.to_string().contains("timeout_secs"),
            "{reply:?}"
        );
    }
    assert!(transport.prompts().is_empty());
    assert!(probe.calls.lock().expect("probe requests").is_empty());
}

#[rstest::rstest]
#[case::zero("0")]
#[case::negative("-1")]
#[case::fractional("0.5")]
#[case::out_of_range("2 ** 64")]
#[case::string("'2'")]
#[case::null("null")]
#[tokio::test]
async fn u20_js_run_rejects_invalid_timeouts_on_both_call_kinds(#[case] value: &str) {
    let fixture = script(&u20_shell_plan(), &format!(
        "const options = {{timeout_secs: {value}}};
         const results = await Promise.allSettled([Promise.resolve().then(() => ctx.agent.lens('fixture', options)), Promise.resolve().then(() => ctx.cmd.echo([], options))]);
         return results.map(result => result.status === 'rejected' ? result.reason.message : 'accepted');"
    ));
    let transport = FakeTransport::echo();
    let probe = Arc::new(U20ShellProbe::default());
    let result = run_script_with(
        &fixture,
        transport.clone(),
        2,
        TapeSetup {
            shell_executor: Some(probe.clone()),
            ..TapeSetup::default()
        },
    )
    .await;
    assert!(result.outcome.ok, "{:?}", result.outcome);
    let output = result.outcome.output.expect("script results");
    let replies = output.as_array().expect("per-call outcomes");
    assert_eq!(replies.len(), 2);
    for reply in replies {
        assert!(
            reply
                .as_str()
                .is_some_and(|value| value.contains("timeout_secs")),
            "{output}"
        );
    }
    assert!(transport.prompts().is_empty());
    assert!(probe.calls.lock().expect("probe requests").is_empty());
}
