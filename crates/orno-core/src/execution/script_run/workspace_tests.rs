//! `{ workspace }` on agent and command calls, against real git and a
//! scripted model.

use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use super::tests::{
    FakeTransport, Finished, Script, TapeSetup, run_script_with, script, text_reply,
    without_kept_worktrees,
};
use super::worktree_tests::Fixture;
use super::*;
use crate::llm::OrnoChatToolCall;
use crate::node::AgentNodeRequest;
use crate::sandbox::probe_test::{Probe, with_heartbeat};

/// A coder that writes `<prompt>` into `note.txt` (a relative path) on its
/// first turn and stops on its second; its declared root is `main`.
fn spec() -> Value {
    json!({
        "budget": { "max_agent_calls": 4, "max_cmd_calls": 8, "timeout_secs": 30 },
        "git": { "repo": ".", "max_worktrees": 4 },
        "agents": { "coder": {
            "model": "m",
            "provider": "openai",
            "allowed_tools": ["Write"],
            "policy": {
                "max_iterations": 3,
                "max_total_tokens": 1000,
                "max_tool_calls": 2,
                "max_subagent_depth": 0,
                "allow_mutations": true,
                "allow_network": false,
                "max_parse_retries": 0,
                "roots": ["."],
            },
        } },
        "commands": {
            "git": { "argv": ["git"] },
            "pwd": { "argv": ["pwd"] },
            "cat": { "argv": ["cat", "note.txt"] },
            "jailed": {
                "argv": ["sh", "-c", "echo jailed > note.txt"],
                "sandbox": { "ro": [], "rw": [std::env::current_dir().expect("cwd")], "network": false },
            },
        },
    })
}

fn writer() -> Arc<FakeTransport> {
    FakeTransport::new(|req| {
        if !req.messages.is_empty() {
            return Ok(text_reply("done"));
        }
        let mut reply = text_reply("");
        reply.finish_reason = Some("tool_calls".to_string());
        reply.tool_calls = vec![OrnoChatToolCall {
            call_id: "c1".to_string(),
            fn_name: "Write".to_string(),
            fn_arguments: json!({ "path": "note.txt", "content": req.prompt.to_string() }),
        }];
        Ok(reply)
    })
}

async fn run(fx: &Fixture, s: &Script) -> Finished {
    let setup = TapeSetup {
        repo: Some(fx.path()),
        builtin_tools: true,
        ..TapeSetup::default()
    };
    run_script_with(s, writer(), 4, setup).await
}

fn output(done: &Finished) -> Value {
    assert!(done.outcome.ok, "{:?}", done.outcome);
    done.outcome.output.clone().expect("output")
}

#[tokio::test]
async fn an_agent_writes_into_its_worktree_and_not_the_main_checkout() {
    let fx = Fixture::new();
    let s = script(
        &spec(),
        "const w = await ctx.worktree.create({ name: \"a\" });\n\
         await ctx.agent.coder(\"inside\", { workspace: w });\n\
         return (await ctx.cmd.cat([], { workspace: w })).stdout;",
    );

    let done = run(&fx, &s).await;

    assert_eq!(output(&done), json!("inside"));
    assert!(!fx.path().join("note.txt").exists());
}

#[tokio::test]
async fn parallel_agents_in_two_worktrees_keep_their_own_files() {
    let fx = Fixture::new();
    let s = script(
        &spec(),
        "const [a, b] = await Promise.all([\n\
           ctx.worktree.create({ name: \"a\" }),\n\
           ctx.worktree.create({ name: \"b\" }),\n\
         ]);\n\
         await Promise.all([\n\
           ctx.agent.coder(\"from a\", { workspace: a }),\n\
           ctx.agent.coder(\"from b\", { workspace: b }),\n\
         ]);\n\
         const read = async (w) => (await ctx.cmd.cat([], { workspace: w })).stdout;\n\
         return [await read(a), await read(b)];",
    );

    let done = run(&fx, &s).await;

    assert_eq!(output(&done), json!(["from a", "from b"]));
}

#[tokio::test]
async fn a_command_runs_with_the_worktree_as_its_directory() {
    let fx = Fixture::new();
    let s = script(
        &spec(),
        "const w = await ctx.worktree.create({ name: \"c\" });\n\
         const top = await ctx.cmd.git([\"rev-parse\", \"--show-toplevel\"], { workspace: w });\n\
         const here = await ctx.cmd.pwd([], { workspace: w });\n\
         return { path: w.path, top: top.stdout.trim(), here: here.stdout.trim() };",
    );

    let done = run(&fx, &s).await;

    let out = output(&done);
    assert_eq!(out["top"], out["path"]);
    assert_eq!(out["here"], out["path"]);
}

/// Each forgery is caught in the script and the call never starts.
#[rstest::rstest]
#[case::moved_path("{ ...w, path: w.path + \"x\" }", "this run keeps it at")]
#[case::never_created(
    "{ ...w, name: \"ghost\", path: w.path.replace(/a$/, \"ghost\") }",
    "does not exist"
)]
#[case::unsafe_name("{ ...w, name: \"../a\" }", "invalid worktree name")]
#[tokio::test]
async fn a_forged_workspace_is_rejected(#[case] forged: &str, #[case] reason: &str) {
    let fx = Fixture::new();
    let s = script(
        &spec(),
        &format!(
            "const w = await ctx.worktree.create({{ name: \"a\" }});\n\
             const bad = {forged};\n\
             const seen = [];\n\
             for (const call of [\n\
               () => ctx.agent.coder(\"x\", {{ workspace: bad }}),\n\
               () => ctx.cmd.pwd([], {{ workspace: bad }}),\n\
             ]) {{\n\
               try {{ await call(); seen.push(\"ran\"); }} catch (e) {{ seen.push(e.message); }}\n\
             }}\n\
             return seen;"
        ),
    );

    let done = run(&fx, &s).await;

    let seen = output(&done);
    for message in seen.as_array().expect("messages") {
        assert!(message.as_str().expect("text").contains(reason), "{seen}");
    }
    assert!(!fx.path().join("note.txt").exists());
}

#[tokio::test]
async fn a_worktree_whose_directory_vanished_is_rejected() {
    let fx = Fixture::new();
    let s = script(
        &spec(),
        "const w = await ctx.worktree.create({ name: \"a\" });\n\
         await ctx.cmd.git([\"-C\", w.path, \"worktree\", \"remove\", \"--force\", w.path]);\n\
         try { await ctx.cmd.pwd([], { workspace: w }); return \"ran\"; }\n\
         catch (e) { return e.message; }",
    );

    let done = run(&fx, &s).await;

    assert!(
        output(&done)
            .as_str()
            .expect("text")
            .contains("already removed")
    );
}

#[tokio::test]
async fn a_workspace_without_a_git_block_is_rejected() {
    let mut plain = spec();
    plain.as_object_mut().expect("object").remove("git");
    let s = script(
        &plain,
        "try { await ctx.cmd.pwd([], { workspace: { name: \"a\", path: \"/tmp/a\" } }); return \"ran\"; }\n\
         catch (e) { return e.message; }",
    );

    let done = run_script_with(&s, writer(), 1, TapeSetup::default()).await;

    assert!(
        output(&done)
            .as_str()
            .expect("text")
            .contains("`git` block")
    );
}

#[tokio::test]
async fn a_malformed_workspace_throws_before_the_call() {
    let fx = Fixture::new();
    let s = script(
        &spec(),
        "try { await ctx.cmd.pwd([], { workspace: \"a\" }); return \"ran\"; }\n\
         catch (e) { return e.message; }",
    );

    let done = run(&fx, &s).await;

    assert!(
        output(&done)
            .as_str()
            .expect("text")
            .contains("ctx.worktree.create returned")
    );
}

const BOUND: &str = "const w = await ctx.worktree.create({ name: \"a\" });\n\
     await ctx.agent.coder(\"hi\", { workspace: w });\n\
     const r = await ctx.cmd.git([\"status\", \"--short\"], { workspace: w });\n\
     return { stdout: r.stdout };";

#[tokio::test]
async fn replay_serves_bound_calls_without_the_repository() {
    let fx = Fixture::new();
    let tape = tempfile::tempdir().expect("tempdir");
    let path = tape.path().join("run.ndjson");
    let recorded = run_script_with(
        &script(&spec(), BOUND),
        writer(),
        4,
        TapeSetup {
            record_to: Some(path.clone()),
            repo: Some(fx.path()),
            builtin_tools: true,
            ..TapeSetup::default()
        },
    )
    .await;
    assert_eq!(output(&recorded)["stdout"], json!("?? note.txt\n"));
    let again = script(&spec(), BOUND);
    let repo = fx.path();
    drop(fx);

    let replayed = run_script_with(
        &again,
        writer(),
        4,
        TapeSetup {
            replay: Some(ReplayTape::load(&path, OnMiss::Fail).expect("recording loads")),
            ..TapeSetup::default()
        },
    )
    .await;

    assert_eq!(replayed.outcome.output, recorded.outcome.output);
    assert_eq!(
        without_kept_worktrees(&replayed.events),
        without_kept_worktrees(&recorded.events)
    );
    assert!(!repo.exists(), "replay recreated nothing");
}

/// A recording made in one checkout answers a run in another: the hash of a
/// bound call holds the worktree's name, not where it lives.
#[tokio::test]
async fn a_recording_matches_a_run_in_a_different_checkout() {
    let first = Fixture::new();
    let tape = tempfile::tempdir().expect("tempdir");
    let path = tape.path().join("run.ndjson");
    let recorded = run_script_with(
        &script(&spec(), BOUND),
        writer(),
        4,
        TapeSetup {
            record_to: Some(path.clone()),
            repo: Some(first.path()),
            builtin_tools: true,
            ..TapeSetup::default()
        },
    )
    .await;
    let second = Fixture::new();
    assert_ne!(first.path(), second.path());

    let resumed = run_script_with(
        &script(&spec(), BOUND),
        writer(),
        4,
        TapeSetup {
            replay: Some(ReplayTape::load(&path, OnMiss::Fail).expect("recording loads")),
            repo: Some(second.path()),
            builtin_tools: true,
            ..TapeSetup::default()
        },
    )
    .await;

    assert_eq!(output(&resumed), output(&recorded));
    assert!(
        !second.path().join(".git/orno-worktrees").exists(),
        "every call came from the recording"
    );
}

#[test]
fn binding_an_agent_replaces_the_first_root_and_mounts_the_worktree() {
    let mut value = spec();
    value["agents"]["coder"]["policy"]["roots"] = json!(["/main", "/extra"]);
    value["agents"]["coder"]["allowed_tools"] = json!(["Write", "Bash"]);
    value["agents"]["coder"]["policy"]["allow_network"] = json!(true);
    value["agents"]["coder"]["policy"]["allowed_domains"] = json!(["example.com"]);
    value["agents"]["coder"]["policy"]["sandbox"] =
        json!({ "ro": [], "rw": ["/main"], "network": false });
    let s = script(&value, "return 1;");
    let mut request =
        AgentNodeRequest::for_call("coder", String::new(), &s.spec.agents["coder"], None)
            .expect("request");

    request.bind_workspace(Path::new("/wt/a"));

    let roots: Vec<_> = request
        .policy
        .roots
        .iter()
        .map(|root| root.path().to_str().expect("utf8"))
        .collect();
    assert_eq!(roots, ["/wt/a", "/extra"]);
    let rw = &request.policy.sandbox.expect("sandbox").rw;
    assert_eq!(
        rw,
        &[PathBuf::from("/wt/a")],
        "the main checkout is no longer writable"
    );
}

#[test]
fn binding_moves_sandbox_mounts_from_the_main_checkout_into_the_worktree() {
    let main = tempfile::tempdir().expect("main");
    let wt = tempfile::tempdir().expect("worktree");
    let other = tempfile::tempdir().expect("other");
    let (main_dir, wt_dir) = (
        main.path().canonicalize().expect("canonical"),
        wt.path().canonicalize().expect("canonical"),
    );
    for dir in [
        main_dir.join("out"),
        main_dir.join("docs"),
        wt_dir.join("out"),
    ] {
        std::fs::create_dir(dir).expect("mkdir");
    }
    let other_dir = other.path().canonicalize().expect("canonical");
    let mut value = spec();
    value["agents"]["coder"]["policy"]["roots"] = json!([main_dir]);
    value["agents"]["coder"]["allowed_tools"] = json!(["Write", "Bash"]);
    value["agents"]["coder"]["policy"]["allow_network"] = json!(true);
    value["agents"]["coder"]["policy"]["allowed_domains"] = json!(["example.com"]);
    value["agents"]["coder"]["policy"]["sandbox"] = json!({
        "ro": [main_dir.join("docs"), other_dir],
        "rw": [main_dir, main_dir.join("out")],
        "network": false,
    });
    let s = script(&value, "return 1;");
    let mut request =
        AgentNodeRequest::for_call("coder", String::new(), &s.spec.agents["coder"], None)
            .expect("request");

    request.bind_workspace(&wt_dir);

    let sandbox = request.policy.sandbox.expect("sandbox");
    assert_eq!(sandbox.rw, [wt_dir.clone(), wt_dir.join("out")]);
    // `docs` is missing from the worktree, so its mount is dropped; the
    // mount outside the main checkout stays as declared.
    assert_eq!(sandbox.ro, [other_dir]);
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[tokio::test]
async fn a_sandboxed_command_can_write_in_its_worktree() {
    let fx = Fixture::new();
    let s = script(
        &spec(),
        "const w = await ctx.worktree.create({ name: \"a\" });\n\
         const jailed = await ctx.cmd.jailed([], { workspace: w });\n\
         const seen = await ctx.cmd.cat([], { workspace: w });\n\
         return [jailed.exit_code, seen.stdout];",
    );
    let setup = TapeSetup {
        repo: Some(fx.path()),
        bwrap: Some(Arc::new(
            crate::sandbox::Bwrap::locate().expect("bubblewrap is required for the sandbox tests"),
        )),
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, writer(), 1, setup).await;

    assert_eq!(output(&done), json!([0, "jailed\n"]));
}

#[test]
fn binding_a_read_only_agent_preserves_mount_classification() {
    let main = tempfile::tempdir().expect("main");
    let workspace = tempfile::tempdir().expect("workspace");
    let main = main.path().canonicalize().expect("main path");
    let workspace = workspace.path().canonicalize().expect("workspace path");
    std::fs::create_dir(workspace.join("docs")).expect("workspace docs");
    let mut value = spec();
    value["agents"]["coder"]["policy"]["roots"] = json!([main]);
    value["agents"]["coder"]["allowed_tools"] = json!(["Bash"]);
    value["agents"]["coder"]["policy"]["allow_network"] = json!(true);
    value["agents"]["coder"]["policy"]["sandbox"] =
        json!({ "ro": [main.join("docs")], "rw": [], "network": false });
    let s = script(&value, "return 1;");
    let mut request =
        AgentNodeRequest::for_call("coder", String::new(), &s.spec.agents["coder"], None)
            .expect("request");

    request.bind_workspace(&workspace);

    let sandbox = request.policy.sandbox.expect("sandbox");
    assert!(
        sandbox.rw.is_empty(),
        "read-only workspace was promoted: {sandbox:?}"
    );
    assert!(sandbox.ro.contains(&workspace), "{sandbox:?}");
    assert!(sandbox.ro.contains(&workspace.join("docs")), "{sandbox:?}");
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[tokio::test]
#[expect(
    clippy::print_stdout,
    reason = "the Linux gate checks real sandbox execution"
)]
async fn a_workspace_bound_ctx_command_cannot_change_a_read_only_sentinel() {
    let fx = Fixture::new();
    let mut value = spec();
    value["commands"]["jailed"] = json!({
        "argv": ["sh", "-c", "test \"$(cat a.txt)\" = one || exit 2; \
            (printf replaced > a.txt) 2>/dev/null && echo wrote || echo refused"],
        "sandbox": { "ro": [], "rw": [], "network": false },
    });
    value["commands"]["sentinel"] = json!({ "argv": ["cat", "a.txt"] });
    let s = script(
        &value,
        r#"const w = await ctx.worktree.create({ name: "read-only" });
           const jailed = await ctx.cmd.jailed([], { workspace: w });
           const sentinel = await ctx.cmd.sentinel([], { workspace: w });
           return [jailed.exit_code, jailed.stdout, sentinel.stdout];"#,
    );
    let setup = TapeSetup {
        repo: Some(fx.path()),
        bwrap: Some(Arc::new(
            crate::sandbox::Bwrap::locate().expect("bubblewrap required"),
        )),
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, writer(), 1, setup).await;

    assert_eq!(output(&done), json!([0, "refused\n", "one\n"]));
    assert_eq!(
        std::fs::read_to_string(fx.path().join("a.txt")).expect("checkout sentinel"),
        "one\n"
    );
    println!("bwrap_executed: workspace_ctx_cmd");
}

#[rstest::rstest]
#[case::agent_mount(true, Probe::RebaseMount)]
#[case::agent_old_root(true, Probe::RebaseOldRoot)]
#[case::command_mount(false, Probe::RebaseMount)]
#[case::command_old_root(false, Probe::RebaseOldRoot)]
#[case::command_current_dir(false, Probe::RebaseCurrentDir)]
#[tokio::test(flavor = "current_thread")]
async fn a_workspace_bound_call_leaves_the_runtime_free_during_mount_rebasing(
    #[case] agent: bool,
    #[case] probe: Probe,
) {
    let fx = Fixture::new();
    let here = std::env::current_dir()
        .and_then(|dir| dir.canonicalize())
        .expect("current dir");
    let mount = if agent {
        fx.path().join("a.txt")
    } else {
        // The test runner uses the process cwd as the origin for command mounts.
        here.join(fx.path().file_name().expect("unique repo name"))
    };
    let mut value = spec();
    let setup = TapeSetup {
        repo: Some(fx.path()),
        builtin_tools: agent,
        ..TapeSetup::default()
    };
    let call = if agent {
        value["agents"]["coder"]["allowed_tools"] = json!(["Bash"]);
        value["agents"]["coder"]["policy"]["allow_network"] = json!(true);
        value["agents"]["coder"]["policy"]["roots"] = json!([fx.path()]);
        value["agents"]["coder"]["policy"]["sandbox"] =
            json!({ "ro": [mount], "rw": [], "network": false });
        r#"return (await ctx.agent.coder("heartbeat", { workspace: w })).text;"#
    } else {
        value["commands"]["jailed"]["sandbox"] =
            json!({ "ro": [mount], "rw": [], "network": false });
        // No prepared backend is needed to reach the rebase; the command must subsequently refuse.
        r#"try { await ctx.cmd.jailed([], { workspace: w }); }
           catch (e) { return [e.kind, e.message.includes("a sandbox is configured")]; }"#
    };
    let s = script(
        &value,
        &format!(r#"const w = await ctx.worktree.create({{ name: "heartbeat" }}); {call}"#),
    );
    let done = with_heartbeat(
        probe,
        &fx.run_dir().join("heartbeat"),
        run_script_with(&s, FakeTransport::echo(), 1, setup),
    )
    .await;
    if agent {
        assert_eq!(output(&done), json!("echo: heartbeat"));
    } else {
        assert_eq!(output(&done), json!(["executor_error", true]));
    }
}

async fn run_with_registry(
    s: &Script,
    registry: NodeRegistry,
    sink: Arc<crate::events::InMemorySink>,
    tape: ScriptTape,
) -> ScriptRunOutcome {
    let runner = ScriptRunner::new(
        sink,
        Arc::new(registry),
        Arc::default(),
        RunnerConfig::default(),
    );
    let inputs = ScriptRunInputs {
        run_id: "run_test".to_string(),
        spec: Arc::new(s.spec.clone()),
        env: BTreeMap::new(),
        clock_ms: 1_700_000_000_000.0,
        plan_value: s.spec.to_plan_value().expect("plan JSON"),
        tape,
        started_at: Instant::now(),
    };
    runner.run(&s.vm, inputs).await
}

#[tokio::test]
async fn a_worktree_node_alone_neither_binds_nor_cleans_up_a_workspace() {
    let fx = Fixture::new();
    let s = script(
        &spec(),
        r#"const w = await ctx.worktree.create({ name: "fixture" });
           try {
             await ctx.cmd.pwd([], { workspace: w });
             return { bound: true, path: w.path };
           } catch (e) { return { kind: e.kind, path: w.path }; }"#,
    );
    let sink = Arc::new(crate::events::InMemorySink::new());
    let mut registry = NodeRegistry::new();
    registry.register(
        "worktree",
        Arc::new(crate::node::WorktreeExecutor::new(fx.path(), sink.clone())),
    );
    registry.register("shell", Arc::new(crate::node::ShellExecutor::default()));

    let done = run_with_registry(&s, registry, sink.clone(), ScriptTape::default()).await;

    let checkout = fx.run_dir().join("fixture");
    assert!(done.ok, "{done:?}");
    assert_eq!(
        done.output,
        Some(json!({"kind": "executor_error", "path": checkout})),
        "binding through a node-only registration: {done:?}"
    );
    assert_eq!(done.failed_nodes, ["pwd#1"]);
    assert!(done.kept_worktrees.is_empty());
    let events = sink.snapshot();
    let failure = events.iter().find_map(|envelope| match &envelope.event {
        Event::NodeFinished {
            node_id,
            ok: false,
            failure: Some(NodeFailure::ExecutorError { error }),
            ..
        } if node_id == "pwd#1" => Some(error),
        _ => None,
    });
    let error = failure.expect("typed terminal refusal for pwd#1");
    assert!(
        error.contains("workspace") && error.contains("provider"),
        "{error}"
    );
    let path = checkout.to_str().expect("checkout path");
    let listing = fx.git(&["worktree", "list", "--porcelain"]);
    assert!(
        listing
            .lines()
            .any(|line| line.strip_prefix("worktree ") == Some(path)),
        "{listing}"
    );
    assert_eq!(
        fx.git(&["-C", path, "branch", "--show-current"]),
        "orno/run_test/fixture"
    );
    assert_eq!(fx.git(&["-C", path, "status", "--porcelain"]), "");
}

mod explicit_provider {
    use std::sync::Mutex;

    use super::*;
    use crate::error::NodeError;
    use crate::events::InMemorySink;
    use crate::node::{ShellExecutor, WorkspaceProvider, WorktreeExecutor};

    #[derive(Debug, PartialEq, Eq)]
    enum ProviderCall {
        Locate {
            run_id: String,
            name: String,
            path: PathBuf,
        },
        Finish {
            run_id: String,
            ok: bool,
        },
    }

    struct ObservedProvider {
        worktrees: Arc<WorktreeExecutor>,
        calls: Mutex<Vec<ProviderCall>>,
    }

    #[async_trait::async_trait]
    impl WorkspaceProvider for ObservedProvider {
        async fn locate(&self, run_id: &str, name: &str, path: &str) -> Result<PathBuf, NodeError> {
            self.calls
                .lock()
                .expect("provider calls")
                .push(ProviderCall::Locate {
                    run_id: run_id.to_owned(),
                    name: name.to_owned(),
                    path: PathBuf::from(path),
                });
            WorkspaceProvider::locate(self.worktrees.as_ref(), run_id, name, path).await
        }

        async fn finish_run(&self, run_id: &str, run_ok: bool) -> Vec<String> {
            self.calls
                .lock()
                .expect("provider calls")
                .push(ProviderCall::Finish {
                    run_id: run_id.to_owned(),
                    ok: run_ok,
                });
            self.worktrees.finish_run(run_id, run_ok).await
        }
    }

    struct StandaloneProvider {
        directory: PathBuf,
        calls: Mutex<Vec<ProviderCall>>,
    }

    #[async_trait::async_trait]
    impl WorkspaceProvider for StandaloneProvider {
        async fn locate(&self, run_id: &str, name: &str, path: &str) -> Result<PathBuf, NodeError> {
            self.calls
                .lock()
                .expect("provider calls")
                .push(ProviderCall::Locate {
                    run_id: run_id.to_owned(),
                    name: name.to_owned(),
                    path: PathBuf::from(path),
                });
            Ok(self.directory.clone())
        }

        async fn finish_run(&self, run_id: &str, run_ok: bool) -> Vec<String> {
            self.calls
                .lock()
                .expect("provider calls")
                .push(ProviderCall::Finish {
                    run_id: run_id.to_owned(),
                    ok: run_ok,
                });
            vec![self.directory.to_str().expect("provider path").to_owned()]
        }
    }

    #[tokio::test]
    async fn a_standalone_provider_supplies_the_bound_cwd_and_retained_path() {
        let supplied_dir = tempfile::tempdir().expect("handle directory");
        let provider_dir = tempfile::tempdir().expect("provider directory");
        let supplied = supplied_dir.path().canonicalize().expect("handle path");
        let resolved = provider_dir.path().canonicalize().expect("provider path");
        assert_ne!(supplied, resolved);
        let handle = json!({ "name": "standalone", "path": supplied });
        let s = script(
            &spec(),
            &format!(
                r#"return (await ctx.cmd.pwd(["-P"], {{ workspace: {handle} }})).stdout.trim();"#
            ),
        );
        let sink = Arc::new(InMemorySink::new());
        let provider = Arc::new(StandaloneProvider {
            directory: resolved.clone(),
            calls: Mutex::default(),
        });
        let mut registry = NodeRegistry::new();
        registry.register("shell", Arc::new(ShellExecutor::default()));
        registry.register_workspace_provider(provider.clone());

        let done = run_with_registry(&s, registry, sink.clone(), ScriptTape::default()).await;

        assert!(done.ok, "{done:?}");
        assert!(done.failed_nodes.is_empty(), "{done:?}");
        assert_eq!(done.output, Some(json!(resolved)));
        assert_eq!(
            *provider.calls.lock().expect("provider calls"),
            [
                ProviderCall::Locate {
                    run_id: "run_test".to_string(),
                    name: "standalone".to_string(),
                    path: supplied,
                },
                ProviderCall::Finish {
                    run_id: "run_test".to_string(),
                    ok: true,
                },
            ]
        );
        let expected = [resolved.to_str().expect("provider path")];
        assert_eq!(done.kept_worktrees, expected);
        assert!(matches!(
            &sink.snapshot().last().expect("run finished").event,
            Event::RunFinished { ok: true, kept_worktrees, .. } if *kept_worktrees == expected
        ));
        assert!(resolved.is_dir());
    }

    async fn record_resume_prefix(value: &mut Value, marker: &Path) -> (ReplayTape, String) {
        value["commands"]["prefix"] = json!({
            "argv": ["sh", "-c", "touch \"$1\" && printf 'recorded prefix'", "resume-fixture"]
        });
        let call = format!("(await ctx.cmd.prefix({})).stdout", json!([marker]));
        let prefix = script(value, &format!("return {call};"));
        let path = prefix.dir.path().join("prefix.ndjson");
        let original = run_script_with(
            &prefix,
            FakeTransport::echo(),
            1,
            TapeSetup {
                record_to: Some(path.clone()),
                ..TapeSetup::default()
            },
        )
        .await;
        assert_eq!(output(&original), json!("recorded prefix"));
        std::fs::remove_file(marker).expect("recording ran the prefix");
        let tape = ReplayTape::load(&path, OnMiss::GoLive).expect("recording loads");
        assert_eq!(tape.unused(), 1);
        let verify = format!(
            r#"if ({call} !== "recorded prefix") throw new Error("prefix was not replayed");"#
        );
        (tape, verify)
    }

    #[rstest::rstest]
    #[case::succeeded(false, false)]
    #[case::failed(true, false)]
    #[case::resumed_success(false, true)]
    #[tokio::test]
    async fn an_explicit_provider_binds_commands_and_finalizes_real_checkouts(
        #[case] fail: bool,
        #[case] resume: bool,
    ) {
        let fx = Fixture::new();
        let mut value = spec();
        value["commands"]["touch"] = json!({
            "argv": ["sh", "-c", "test \"$(pwd -P)\" = \"$1\" && touch keep.txt", "workspace-fixture"]
        });
        let marker = fx.path().join("prefix-launched");
        let (replay, verify_prefix) = if resume {
            let (tape, verify) = record_resume_prefix(&mut value, &marker).await;
            (Some(tape), verify)
        } else {
            (None, String::new())
        };
        let after_commands = if fail {
            "throw new Error(cwd);"
        } else {
            "return cwd;"
        };
        let s = script(
            &value,
            &format!(
                r#"{verify_prefix}
                   const clean = await ctx.worktree.create({{ name: "clean" }});
                   const dirty = await ctx.worktree.create({{ name: "dirty" }});
                   const cwd = (await ctx.cmd.pwd([], {{ workspace: clean }})).stdout.trim();
                   await ctx.cmd.touch([dirty.path], {{ workspace: dirty }});
                   {after_commands}"#
            ),
        );
        let sink = Arc::new(InMemorySink::new());
        let worktrees = Arc::new(WorktreeExecutor::new(fx.path(), sink.clone()));
        let provider = Arc::new(ObservedProvider {
            worktrees: worktrees.clone(),
            calls: Mutex::default(),
        });
        let mut registry = NodeRegistry::new();
        registry.register("worktree", worktrees);
        registry.register("shell", Arc::new(ShellExecutor::default()));
        registry.register_workspace_provider(provider.clone());
        let tape = ScriptTape {
            replay,
            ..ScriptTape::default()
        };

        let done = run_with_registry(&s, registry, sink.clone(), tape).await;
        assert!(
            !marker.exists(),
            "resume launched the already recorded command"
        );

        let clean = fx.run_dir().join("clean");
        let dirty = fx.run_dir().join("dirty");
        let cwd = clean.to_str().expect("clean checkout path");
        assert_eq!(done.ok, !fail, "{done:?}");
        assert!(done.failed_nodes.is_empty(), "{done:?}");
        if fail {
            let Some(RunFailure::Exception { message, .. }) = &done.error else {
                panic!("expected the deliberate exception after the commands: {done:?}");
            };
            assert_eq!(message, cwd);
        } else {
            assert_eq!(done.output, Some(json!(cwd)));
        }
        assert_eq!(
            *provider.calls.lock().expect("provider calls"),
            [
                ProviderCall::Locate {
                    run_id: "run_test".to_string(),
                    name: "clean".to_string(),
                    path: clean.clone(),
                },
                ProviderCall::Locate {
                    run_id: "run_test".to_string(),
                    name: "dirty".to_string(),
                    path: dirty.clone(),
                },
                ProviderCall::Finish {
                    run_id: "run_test".to_string(),
                    ok: !fail
                },
            ]
        );
        assert_eq!(clean.exists(), fail);
        assert!(dirty.join("keep.txt").is_file());
        let expected: Vec<_> = if fail {
            vec![clean, dirty]
        } else {
            vec![dirty]
        };
        let expected: Vec<_> = expected
            .into_iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        assert_eq!(done.kept_worktrees, expected);
        assert!(matches!(
            &sink.snapshot().last().expect("run finished").event,
            Event::RunFinished { ok, kept_worktrees, .. } if *ok != fail && *kept_worktrees == expected
        ));
    }

    #[tokio::test]
    async fn strict_replay_never_calls_a_registered_workspace_provider() {
        let fx = Fixture::new();
        let s = script(&spec(), BOUND);
        let path = s.dir.path().join("workspace.ndjson");
        let repo = fx.path();
        let recorded = run_script_with(
            &s,
            writer(),
            1,
            TapeSetup {
                record_to: Some(path.clone()),
                repo: Some(repo.clone()),
                builtin_tools: true,
                ..TapeSetup::default()
            },
        )
        .await;
        assert_eq!(output(&recorded), json!({"stdout": "?? note.txt\n"}));
        drop(fx);

        let sink = Arc::new(InMemorySink::new());
        let provider = Arc::new(ObservedProvider {
            worktrees: Arc::new(WorktreeExecutor::new(repo.clone(), sink.clone())),
            calls: Mutex::default(),
        });
        let mut registry = NodeRegistry::new();
        registry.register_workspace_provider(provider.clone());
        assert!(registry.workspace_provider().is_some());
        let tape = ScriptTape {
            replay: Some(ReplayTape::load(&path, OnMiss::Fail).expect("recording loads")),
            ..ScriptTape::default()
        };

        let replayed = run_with_registry(&s, registry, sink, tape).await;

        assert!(provider.calls.lock().expect("provider calls").is_empty());
        assert!(replayed.ok, "{replayed:?}");
        assert_eq!(replayed.output, recorded.outcome.output);
        assert!(replayed.failed_nodes.is_empty());
        assert!(replayed.kept_worktrees.is_empty());
        assert!(!repo.exists(), "replay recreated the repository");
    }
}
