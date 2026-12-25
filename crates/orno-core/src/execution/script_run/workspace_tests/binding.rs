//! Calls bound to a worktree and the sandbox mounts they get.

use super::*;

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
