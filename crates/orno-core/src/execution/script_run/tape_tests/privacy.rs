//! Recordings and replies keep secrets and personal data out.

use super::*;
use crate::llm::{OrnoChatMessage, OrnoChatToolCall};

fn assert_privacy_rejection(entry: &Value, rejected: &Value) {
    assert_eq!(rejected["name"], "OrnoError");
    assert_eq!(rejected["kind"], "privacy_blocked");
    assert!(
        rejected["message"]
            .as_str()
            .is_some_and(|message| !message.trim().is_empty())
    );
    assert_eq!(entry["failure"], json!({ "kind": "privacy_blocked" }));
    assert_eq!(
        entry["result"]["rejected"],
        json!({ "kind": "privacy_blocked", "message": rejected["message"] })
    );
}

#[tokio::test]
async fn a_recording_holds_no_secret_value() {
    let secret = "hunter2-hunter2";
    let mut spec = spec_json(&budget(8, 30));
    spec["commands"]["leak"] = json!({
        "argv": ["sh", "-c", "printf '%s-%s\n' hunter2 hunter2; printf '%s-%s\n' hunter2 hunter2 >&2; exit 2"],
    });
    let s = script(&spec, "return await ctx.cmd.leak();");
    let dir = tmp();
    let rec = dir.path().join("run.ndjson");
    let setup = TapeSetup {
        record_to: Some(rec.clone()),
        redactor: Some(Arc::new(Redactor::new(&BTreeMap::from([(
            "TOKEN".to_string(),
            secret.to_string(),
        )])))),
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, FakeTransport::echo(), 1, setup).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let output = done.outcome.output.expect("command result");
    assert_eq!(output["exit_code"], 2);
    assert_eq!(output["stdout"], "***\n");
    assert_eq!(output["stderr"], "***\n");
    let text = std::fs::read_to_string(&rec).expect("read recording");
    assert!(!text.contains(secret), "{text}");
    assert_eq!(entries(&rec)[1]["result"]["resolved"], output);
}

fn host_settlement_script() -> Script {
    let mut spec = spec_json(&budget(8, 30));
    spec["agents"]["lens"]["policy"]["max_tool_calls"] = json!(1);
    spec["agents"]["lens"]["output_schema"] = json!({ "type": "object", "properties": {
        "privateContact": { "type": "string" }, "public": { "type": "string" },
    }, "required": ["privateContact", "public"] });
    spec["agents"]["lens"]["middleware"]["pii"] = json!({
        "fields": [{ "id": "host-field", "pointer": "/json/privateContact", "action": "redact" }],
        "recognizers": [{ "kind": "regex", "id": "error-text", "pattern": FAILURE_CANARY, "action": "redact" }],
    });
    let body = format!(
        "const resolved = await ctx.agent.lens('pass', {{ phase: 'prepare', label: 'x'.repeat(2041) + {private} }});
         let rejected;
         try {{ await ctx.agent.lens('fail'); }}
         catch (error) {{ rejected = {{ name: error.name, kind: error.kind, error: error.error, message: error.message }}; }}
         const successBranch = resolved.json.privateContact === '[REDACTED:FIELD]' ? 'safe' : 'unexpected';
         const failureBranch = rejected?.kind === 'executor_error' && rejected.error === rejected.message &&
                               rejected.message.includes('host rejected [REDACTED:REGEX]') ? 'safe' : 'unexpected';
         return {{ resolved, rejected, successBranch, failureBranch }};",
        private = json!(FAILURE_CANARY),
    );
    script(&spec, &body)
}

#[tokio::test]
async fn host_agent_success_and_rejection_settle_identically_live_recorded_and_replayed() {
    let dir = tmp();
    let rec = dir.path().join("privacy.ndjson");
    let live_setup = TapeSetup {
        agent_executor: Some(Arc::new(AgentHostFixture)),
        ..TapeSetup::default()
    };
    let live = run_script_with(
        &host_settlement_script(),
        FakeTransport::echo(),
        1,
        live_setup,
    )
    .await;
    assert!(live.outcome.ok, "{:?}", live.outcome);
    let output = live.outcome.output.as_ref().expect("outcome");
    assert_eq!(output["successBranch"], "safe");
    assert_eq!(output["failureBranch"], "safe");
    assert_eq!(output["resolved"]["json"]["public"], "kept");
    assert_eq!(output["rejected"]["name"], "OrnoError");

    let record_setup = TapeSetup {
        agent_executor: Some(Arc::new(AgentHostFixture)),
        record_to: Some(rec.clone()),
        ..TapeSetup::default()
    };
    let recorded = run_script_with(
        &host_settlement_script(),
        FakeTransport::echo(),
        1,
        record_setup,
    )
    .await;
    same_stream(&live, &recorded);
    let entries = entries(&rec);
    assert_eq!(entries[1]["result"]["resolved"], output["resolved"]);
    for key in ["kind", "error", "message"] {
        assert_eq!(
            entries[2]["result"]["rejected"][key],
            output["rejected"][key]
        );
    }
    assert_eq!(entries[2]["failure"]["error"], output["rejected"]["error"]);
    assert_eq!(entries[1]["phase"], "prepare");
    let bounded_label = "x".repeat(2041) + &"[REDACTED:REGEX]"[..7];
    assert_eq!(entries[1]["label"], bounded_label);
    for surface in [json!(entries), json!(recorded.events)] {
        let text = surface.to_string();
        // The original label is truncated within `opaque-error-fixture` at 2048 bytes.
        assert!(!text.contains("opaque-"), "{text}");
        assert!(!text.contains(FIELD_CANARY), "{text}");
    }

    let silent = FakeTransport::new(|_| panic!("model reached"));
    let offline = replay(&host_settlement_script(), silent, &rec, OnMiss::Fail).await;
    same_stream(&recorded, &offline);
}

#[tokio::test]
async fn a_transformed_host_agent_result_must_still_match_its_output_schema() {
    let mut spec = spec_json(&budget(4, 30));
    let body = "try { return (await ctx.agent.lens('answer')).json.privateContact; }
                catch (e) { return { name: e.name, kind: e.kind, message: e.message }; }";
    spec["agents"]["lens"]["policy"]["max_tool_calls"] = json!(1);
    spec["agents"]["lens"]["output_schema"] = json!({
        "type": "object",
        "properties": { "privateContact": { "const": FIELD_CANARY }, "public": { "type": "string" } },
        "required": ["privateContact", "public"],
    });
    let setup = |record_to| TapeSetup {
        agent_executor: Some(Arc::new(AgentHostFixture)),
        record_to,
        ..TapeSetup::default()
    };
    let valid = run_script_with(&script(&spec, body), FakeTransport::echo(), 1, setup(None)).await;
    assert_eq!(valid.outcome.output, Some(json!(FIELD_CANARY)));

    spec["agents"]["lens"]["middleware"] = json!({ "pii": { "fields": [
        { "id": "wire-field", "pointer": "/json/privateContact", "action": "redact" }
    ] } });
    let dir = tmp();
    let rec = dir.path().join("schema.ndjson");
    let make = || script(&spec, body);
    let live = run_script_with(&make(), FakeTransport::echo(), 1, setup(None)).await;
    let recorded =
        run_script_with(&make(), FakeTransport::echo(), 1, setup(Some(rec.clone()))).await;
    same_stream(&live, &recorded);
    let rejected = recorded.outcome.output.as_ref().expect("caught refusal");
    assert_privacy_rejection(&entries(&rec)[1], rejected);
    assert_eq!(recorded.outcome.failed_nodes, ["lens#1"]);
    let before = std::fs::read_to_string(&rec).expect("recorded tape");
    assert!(!before.contains(FIELD_CANARY), "{before}");
    assert!(!json!(recorded.events).to_string().contains(FIELD_CANARY));

    let silent = FakeTransport::new(|_| panic!("model reached"));
    let offline = replay(&make(), silent, &rec, OnMiss::Fail).await;
    same_stream(&recorded, &offline);
    assert_eq!(
        std::fs::read_to_string(&rec).expect("replayed tape"),
        before
    );
}

fn protected_argv_script(protected: &str, ticks: &Path, redact_email: bool) -> Script {
    let mut spec = spec_json(&budget(4, 30));
    if redact_email {
        spec["middleware"]["pii"] = email_pii("redact");
    }
    spec["commands"]["tick"] = json!({
        "argv": ["sh", "-c", "printf '%s\n' \"$1\" >> \"$2\"", "tick"],
    });
    let body = format!(
        "const log = {path};
             let refused;
             try {{ await ctx.cmd.tick([{protected}, log]); }}
             catch (e) {{ refused = {{ name: e.name, kind: e.kind, message: e.message }}; }}
             const safe = await ctx.cmd.tick(['ordinary input', log]);
             return {{ refused, safe: safe.ok }};",
        path = json!(ticks),
        protected = json!(protected),
    );
    script(&spec, &body)
}

#[tokio::test]
async fn protected_command_args_are_refused_before_the_command_can_write() {
    let secret = "opaque-argument-secret";
    let declared_secret = Arc::new(Redactor::new(&BTreeMap::from([(
        "TOKEN".to_string(),
        secret.to_string(),
    )])));
    for (protected, redactor) in [(CONTACT_CANARY, None), (secret, Some(declared_secret))] {
        let dir = tmp();
        let ticks = dir.path().join("ticks");
        let rec = dir.path().join("argv.ndjson");
        let redact_email = redactor.is_none();
        let make = || protected_argv_script(protected, &ticks, redact_email);
        let live_setup = TapeSetup {
            redactor: redactor.clone(),
            ..TapeSetup::default()
        };
        let live = run_script_with(&make(), FakeTransport::echo(), 1, live_setup).await;
        assert_eq!(lines(&ticks), ["ordinary input"]);
        let setup = TapeSetup {
            redactor: redactor.clone(),
            record_to: Some(rec.clone()),
            ..TapeSetup::default()
        };
        let recorded = run_script_with(&make(), FakeTransport::echo(), 1, setup).await;
        same_stream(&live, &recorded);
        let effects = std::fs::read_to_string(&ticks).expect("safe command writes");
        assert_eq!(effects, "ordinary input\nordinary input\n");
        let output = recorded.outcome.output.as_ref().expect("caught refusal");
        assert_eq!(output["safe"], true);
        assert_privacy_rejection(&entries(&rec)[1], &output["refused"]);
        assert_eq!(recorded.outcome.failed_nodes, ["tick#1"]);
        let before = std::fs::read_to_string(&rec).expect("recorded tape");
        assert!(!before.contains(protected), "{before}");
        assert!(!json!(recorded.events).to_string().contains(protected));

        let setup = TapeSetup {
            redactor,
            replay: Some(ReplayTape::load(&rec, OnMiss::Fail).expect("recording loads")),
            ..TapeSetup::default()
        };
        let silent = FakeTransport::new(|_| panic!("model reached"));
        let offline = run_script_with(&make(), silent, 1, setup).await;
        same_stream(&recorded, &offline);
        assert_eq!(
            std::fs::read_to_string(&ticks).expect("command effects"),
            effects
        );
        assert_eq!(
            std::fs::read_to_string(&rec).expect("replayed tape"),
            before
        );
    }
}

fn repo_with_protected_ref() -> (WorktreeFixture, String) {
    let repo = WorktreeFixture::new();
    repo.git(&["branch", FIELD_CANARY, "HEAD"]);
    let base_sha = repo.git(&["rev-parse", FIELD_CANARY]);
    (repo, base_sha)
}

fn protected_git_ref_script() -> Script {
    let mut spec = spec_json(&budget(4, 30));
    spec["git"] = json!({ "repo": ".", "max_worktrees": 2 });
    spec["middleware"]["pii"] = json!({ "recognizers": [{
        "kind": "regex", "id": "private-ref", "pattern": FIELD_CANARY, "action": "redact"
    }] });
    let body = format!(
        "let refused;
         try {{ await ctx.worktree.create({{ name: 'private-target', base: {} }}); }}
         catch (e) {{ refused = {{ name: e.name, kind: e.kind, message: e.message }}; }}
         const safe = await ctx.worktree.create({{ name: 'control', base: 'HEAD' }});
         throw new Error(JSON.stringify({{ refused, base: safe.base_sha }}));",
        json!(FIELD_CANARY)
    );
    script(&spec, &body)
}

fn protected_worktree_results(run: &Finished) -> Value {
    let Some(RunFailure::Exception { message, .. }) = &run.outcome.error else {
        panic!(
            "expected the script to keep its worktrees: {:?}",
            run.outcome
        );
    };
    assert_eq!(run.outcome.failed_nodes, ["worktree#1"]);
    serde_json::from_str(message).expect("worktree results in exception")
}

#[tokio::test]
async fn a_protected_git_ref_is_refused_before_worktree_creation() {
    let dir = tmp();
    let rec = dir.path().join("worktree.ndjson");
    let (live_repo, live_base_sha) = repo_with_protected_ref();
    let live_setup = TapeSetup {
        repo: Some(live_repo.path()),
        ..TapeSetup::default()
    };
    let live = run_script_with(
        &protected_git_ref_script(),
        FakeTransport::echo(),
        1,
        live_setup,
    )
    .await;
    let live_details = protected_worktree_results(&live);
    assert_eq!(live_details["base"], live_base_sha.trim());
    assert!(!json!(live.events).to_string().contains(FIELD_CANARY));

    let (repo, base_sha) = repo_with_protected_ref();
    let setup = TapeSetup {
        repo: Some(repo.path()),
        record_to: Some(rec.clone()),
        ..TapeSetup::default()
    };
    let recorded =
        run_script_with(&protected_git_ref_script(), FakeTransport::echo(), 1, setup).await;
    let details = protected_worktree_results(&recorded);
    assert_eq!(details["base"], base_sha.trim());
    assert_privacy_rejection(&entries(&rec)[1], &details["refused"]);
    assert_eq!(live_details["refused"], details["refused"]);
    let list_run_refs = [
        "for-each-ref",
        "--format=%(refname:short)",
        "refs/heads/orno/run_test/",
    ];
    let refs = repo.git(&list_run_refs);
    assert_eq!(refs.trim(), "orno/run_test/control");
    assert_eq!(live_repo.git(&list_run_refs), refs);
    for repo in [&live_repo, &repo] {
        assert!(repo.run_dir().join("control").is_dir());
        assert!(!repo.run_dir().join("private-target").exists());
    }
    for surface in [
        json!(recorded.events).to_string(),
        std::fs::read_to_string(&rec).expect("recorded tape"),
    ] {
        assert!(!surface.contains(FIELD_CANARY), "{surface}");
    }

    let silent = FakeTransport::new(|_| panic!("model reached"));
    let offline = replay(&protected_git_ref_script(), silent, &rec, OnMiss::Fail).await;
    assert_eq!(
        without_kept_worktrees(&recorded.events),
        without_kept_worktrees(&offline.events)
    );
    assert_eq!(repo.git(&list_run_refs), refs);
}

#[rstest::rstest]
#[case::registered_secret(false, "retained/***")]
#[case::json_pointer(true, "[REDACTED:FIELD]")]
#[tokio::test]
async fn retained_workspace_paths_are_redacted_in_outcome_and_terminal_event(
    #[case] use_pointer: bool,
    #[case] expected_path: &str,
) {
    struct RetainedPaths(Vec<String>);

    #[async_trait::async_trait]
    impl crate::node::WorkspaceProvider for RetainedPaths {
        async fn locate(&self, _: &str, _: &str, _: &str) -> Result<PathBuf, NodeError> {
            panic!("the script does not bind a workspace")
        }

        async fn finish_run(&self, run_id: &str, run_ok: bool) -> Vec<String> {
            assert_eq!(run_id, "run_test");
            assert!(
                !run_ok,
                "the fixture leaves its worktrees after a failed run"
            );
            self.0.clone()
        }
    }

    let checkout_root = tmp();
    let root = checkout_root.path().display();
    let paths = [
        "retained/control".to_string(),
        format!("retained/{FIELD_CANARY}"),
    ];
    for path in &paths {
        std::fs::create_dir_all(checkout_root.path().join(path)).expect("retained checkout");
    }
    let retained = paths.iter().map(|path| format!("{root}/{path}")).collect();
    let mut registry = NodeRegistry::new();
    registry.register_workspace_provider(Arc::new(RetainedPaths(retained)));

    let mut spec = spec_json(&budget(1, 10));
    let redactor = Arc::new(Redactor::default());
    if use_pointer {
        spec["middleware"]["pii"]["fields"] = json!([
            { "id": "retained-checkout", "pointer": "/kept_worktrees/1", "action": "redact" }
        ]);
    } else {
        redactor.register(FIELD_CANARY);
    }
    let fixture = script(&spec, "throw new Error('keep the fixture checkouts');");
    let sink = Arc::new(InMemorySink::new());
    let runner = ScriptRunner::new(
        sink.clone(),
        Arc::new(registry),
        redactor,
        RunnerConfig::default(),
    );
    let outcome = runner
        .run(
            &fixture.vm,
            ScriptRunInputs {
                run_id: "run_test".to_string(),
                spec: Arc::new(fixture.spec.clone()),
                env: BTreeMap::new(),
                clock_ms: 1_700_000_000_000.0,
                plan_value: fixture.spec.to_plan_value().expect("fixture plan"),
                tape: ScriptTape::default(),
                started_at: Instant::now(),
            },
        )
        .await;

    let protected = if use_pointer {
        expected_path.to_string()
    } else {
        format!("{root}/{expected_path}")
    };
    let expected = [format!("{root}/retained/control"), protected];
    assert!(!outcome.ok, "{outcome:?}");
    assert_eq!(outcome.kept_worktrees, expected);
    let terminal = sink.snapshot();
    let Event::RunFinished {
        kept_worktrees,
        ok: false,
        ..
    } = &terminal.last().expect("terminal event").event
    else {
        panic!("expected a failed run_finished event: {terminal:?}");
    };
    assert_eq!(kept_worktrees, &expected);
}

#[derive(Debug, thiserror::Error)]
#[error("spawn context {context}")]
struct SpawnErrorFixture {
    context: &'static str,
    #[source]
    source: NodeError,
}

#[derive(Default)]
struct ShellSpawnFixture {
    attempts: AtomicUsize,
}

#[async_trait::async_trait]
impl NodeExecutor for ShellSpawnFixture {
    async fn execute(
        &self,
        _run_id: &str,
        _id: &str,
        request: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        panic!("unexpected untyped command dispatch: {request:?}");
    }

    async fn run_shell(
        &self,
        run_id: &str,
        id: &str,
        request: ShellNodeRequest,
    ) -> Result<ShellOutput, NodeError> {
        self.attempts.fetch_add(1, Ordering::Relaxed);
        let error = ShellExecutor::default()
            .run_shell(run_id, id, request)
            .await
            .expect_err("fixture command does not exist");
        let NodeError::Execution { source, .. } = &error else {
            panic!("expected a shell spawn error: {error:?}");
        };
        assert!(
            source
                .downcast_ref::<std::io::Error>()
                .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound)
        );
        // Attach synthetic executor context without putting it in the command request.
        Err(NodeError::Execution {
            id: id.to_string(),
            source: Box::new(SpawnErrorFixture {
                context: FAILURE_CANARY,
                source: error,
            }),
        })
    }
}

#[tokio::test]
async fn command_spawn_rejection_is_sanitized_before_js_and_tape() {
    let dir = tmp();
    let rec = dir.path().join("spawn.ndjson");
    let mut spec = spec_json(&budget(4, 30));
    spec["commands"]["missing"] = json!({ "argv": [dir.path().join("missing-command")] });
    spec["middleware"]["pii"] = json!({ "recognizers": [{
        "kind": "regex", "id": "spawn-context", "pattern": FAILURE_CANARY, "action": "redact"
    }] });
    let make = || {
        script(
            &spec,
            "try { await ctx.cmd.missing(); } catch (e) {
               const safe = e.kind === 'executor_error' && e.error === e.message &&
                            e.message.includes('spawn context [REDACTED:REGEX]');
               return { name: e.name, kind: e.kind, message: e.message, error: e.error, safe };
             }",
        )
    };
    let shell = Arc::new(ShellSpawnFixture::default());
    let setup = |record_to, replay| TapeSetup {
        shell_executor: Some(shell.clone()),
        record_to,
        replay,
        ..TapeSetup::default()
    };
    let silent = || FakeTransport::new(|_| panic!("model reached"));
    let live = run_script_with(&make(), silent(), 1, setup(None, None)).await;
    let recorded = run_script_with(&make(), silent(), 1, setup(Some(rec.clone()), None)).await;
    same_stream(&live, &recorded);
    let rejected = recorded
        .outcome
        .output
        .as_ref()
        .expect("caught executor error");
    assert_eq!(rejected["name"], "OrnoError");
    assert_eq!(rejected["safe"], true, "{rejected}");
    assert_eq!(recorded.outcome.failed_nodes, ["missing#1"]);
    let call = &entries(&rec)[1];
    assert_eq!(call["failure"]["error"], rejected["error"]);
    for key in ["kind", "message", "error"] {
        assert_eq!(call["result"]["rejected"][key], rejected[key]);
    }
    let finished = recorded
        .events
        .iter()
        .find(|line| line["event"]["type"] == "node_finished")
        .expect("node result");
    assert_eq!(finished["event"]["failure"], call["failure"]);
    assert!(!json!(recorded.events).to_string().contains(FAILURE_CANARY));
    assert!(
        !std::fs::read_to_string(&rec)
            .expect("recorded tape")
            .contains(FAILURE_CANARY)
    );

    let tape = ReplayTape::load(&rec, OnMiss::Fail).expect("recording loads");
    let offline = run_script_with(&make(), silent(), 1, setup(None, Some(tape))).await;
    same_stream(&recorded, &offline);
    assert_eq!(shell.attempts.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn command_stdout_and_stderr_are_safe_before_js_branching_and_tape_capture() {
    let dir = tmp();
    let ticks = dir.path().join("ticks");
    let rec = dir.path().join("command.ndjson");
    let mut spec = spec_json(&budget(8, 30));
    spec["middleware"]["pii"] = email_pii("redact");
    spec["commands"]["capture"] = json!({ "argv": ["sh", "-c",
        "printf 'ran\n' >> \"$1\"; printf 'out %s%s\n' fixture-contact @example.invalid; printf 'err %s%s\n' fixture-contact @example.invalid >&2; exit 3",
        "capture", ticks,
    ] });
    let make = || {
        script(
            &spec,
            "const result = await ctx.cmd.capture();
             const branch = result.stdout.trim() === 'out [REDACTED:EMAIL]' &&
                            result.stderr.trim() === 'err [REDACTED:EMAIL]' ? 'safe' : 'unexpected';
             return { result, branch };",
        )
    };
    let live = run_script(&make(), FakeTransport::echo(), 1).await;
    assert_eq!(lines(&ticks), ["ran"]);
    let recorded = record(&make(), FakeTransport::echo(), &rec).await;
    same_stream(&live, &recorded);
    let output = recorded.outcome.output.as_ref().expect("command result");
    assert_eq!(output["branch"], "safe");
    assert_eq!(output["result"]["exit_code"], 3);
    assert_eq!(recorded.outcome.failed_nodes, ["capture#1"]);
    let entries = entries(&rec);
    assert_eq!(entries[1]["result"]["resolved"], output["result"]);
    assert_eq!(
        entries[1]["failure"]["stderr_tail"],
        "err [REDACTED:EMAIL]\n"
    );
    for surface in [json!(entries), json!(recorded.events)] {
        let text = surface.to_string();
        assert!(!text.contains(CONTACT_CANARY), "{text}");
    }

    let silent = FakeTransport::new(|_| panic!("model reached"));
    let offline = replay(&make(), silent, &rec, OnMiss::Fail).await;
    same_stream(&recorded, &offline);
    assert_eq!(
        lines(&ticks),
        ["ran", "ran"],
        "offline replay never reruns the command"
    );
}

#[tokio::test]
async fn pipeline_policy_protects_the_combined_run_output_and_event() {
    let mut spec = spec_json(&budget(4, 30));
    spec["middleware"]["pii"] = email_pii("redact");
    spec["middleware"]["pii"]["fields"] = json!([
        { "id": "run-field", "pointer": "/privateContact", "action": "redact" }
    ]);
    let body = format!(
        "const local = (await ctx.cmd.echo(['fixture-contact'])).stdout.trim();
         const domain = (await ctx.agent.lens('give the domain')).text;
         return {{ address: local + domain, privateContact: {private}, visible: 'kept' }};",
        private = json!(FIELD_CANARY),
    );
    let make = || script(&spec, &body);
    let transport = || FakeTransport::new(|_| Ok(text_reply("@example.invalid")));
    let live = run_script(&make(), transport(), 1).await;
    let dir = tmp();
    let rec = dir.path().join("combined.ndjson");
    let recorded = record(&make(), transport(), &rec).await;
    same_stream(&live, &recorded);

    let expected = json!({
        "address": "[REDACTED:EMAIL]", "privateContact": "[REDACTED:FIELD]", "visible": "kept"
    });
    assert_eq!(recorded.outcome.output.as_ref(), Some(&expected));
    assert_eq!(
        recorded.events.last().expect("terminal event")["event"]["output"],
        expected
    );
    for surface in [
        json!(recorded.events).to_string(),
        std::fs::read_to_string(&rec).expect("recorded tape"),
    ] {
        assert!(!surface.contains(CONTACT_CANARY), "{surface}");
        assert!(!surface.contains(FIELD_CANARY), "{surface}");
    }

    let silent = FakeTransport::new(|_| panic!("model reached"));
    let offline = replay(&make(), silent, &rec, OnMiss::Fail).await;
    same_stream(&recorded, &offline);
}

fn child_handoff_script(opted_out: bool) -> Script {
    let mut spec = spec_json(&budget(8, 30));
    spec["agents"]["child"] = spec["agents"]["lens"].clone();
    spec["agents"]["child"]["model"] = json!("child-model");
    spec["agents"]["lens"]["allowed_tools"] = json!(["subagent.child"]);
    spec["agents"]["lens"]["policy"]["max_subagent_depth"] = json!(1);
    spec["agents"]["lens"]["policy"]["max_iterations"] = json!(2);
    spec["agents"]["lens"]["policy"]["max_tool_calls"] = json!(1);
    if opted_out {
        spec["middleware"]["pii"] = email_pii("redact");
        spec["agents"]["child"]["middleware"]["pii"] = json!(false);
    } else {
        spec["agents"]["child"]["middleware"]["pii"] = email_pii("redact");
    }
    script(
        &spec,
        "const answer = await ctx.agent.lens('parent input');
                 return answer.text === '[REDACTED:EMAIL]' ? 'safe child result' : 'unexpected';",
    )
}

fn child_handoff_transport(opted_out: bool) -> Arc<FakeTransport> {
    FakeTransport::new(move |request| {
        if request.model.as_ref() == "child-model" {
            let response = if opted_out {
                request.prompt.as_ref()
            } else {
                CONTACT_CANARY
            };
            return Ok(text_reply(response));
        }
        if let Some(feedback) = request.messages.iter().find_map(|message| match message {
            OrnoChatMessage::ToolResult { content, .. } => Some(content.as_str()),
            _ => None,
        }) {
            return Ok(text_reply(feedback));
        }
        let prompt = if opted_out {
            CONTACT_CANARY
        } else {
            "safe child input"
        };
        let mut reply = text_reply("");
        reply.finish_reason = Some("tool_calls".to_string());
        reply.tool_calls = vec![OrnoChatToolCall {
            call_id: "child-call".to_string(),
            fn_name: "subagent_child".to_string(),
            fn_arguments: json!({ "prompt": prompt }),
        }];
        Ok(reply)
    })
}

#[tokio::test]
async fn child_handoff_and_originating_policy_replay_safe_events_in_order() {
    for opted_out in [false, true] {
        let make = || child_handoff_script(opted_out);
        let live_transport = child_handoff_transport(opted_out);
        let live = run_script(&make(), live_transport.clone(), 1).await;
        let dir = tmp();
        let rec = dir.path().join("child.ndjson");
        let transport = child_handoff_transport(opted_out);
        let recorded = record(&make(), transport.clone(), &rec).await;
        same_stream(&live, &recorded);
        assert_eq!(
            recorded.outcome.output,
            Some(json!("safe child result")),
            "{opted_out} {:?}",
            recorded.outcome.error
        );
        let prompts = transport.prompts();
        assert_eq!(live_transport.prompts(), prompts);
        assert_eq!(prompts.len(), 3, "parent, child, then parent again");
        assert_eq!(
            prompts[1],
            if opted_out {
                "[REDACTED:EMAIL]"
            } else {
                "safe child input"
            }
        );

        let entries = entries(&rec);
        assert_eq!(
            entries[1]["usage"]["total_tokens"], 45,
            "both parent turns and child turn"
        );
        let expected = [
            "subagent_started",
            "subagent_completed",
            "tool_call_recorded",
        ];
        let event_types: Vec<&str> = recorded
            .events
            .iter()
            .filter_map(|envelope| envelope["event"]["type"].as_str())
            .filter(|kind| expected.contains(kind))
            .collect();
        assert_eq!(event_types, expected);
        for surface in [json!(entries), json!(recorded.events)] {
            let text = surface.to_string();
            assert!(!text.contains(CONTACT_CANARY), "{text}");
        }

        let silent = FakeTransport::new(|_| panic!("model reached"));
        let offline = replay(&make(), silent, &rec, OnMiss::Fail).await;
        same_stream(&recorded, &offline);
    }
}
