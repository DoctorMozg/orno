//! Worktree links that move, and the mounts they get.

use super::*;

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[tokio::test]
#[expect(
    clippy::print_stdout,
    reason = "the Linux gate checks real sandbox execution"
)]
async fn workspace_bound_agent_bash_cannot_change_a_read_only_sentinel() {
    use crate::node::agent::AgentExecutor;
    use crate::node::{AgentNodeRequest, NodeExecutor, NodeRequest};

    let (main, main_dir) = worktree();
    let (_wt, dir) = worktree();
    for path in [main.path(), &dir] {
        std::fs::write(path.join("sentinel"), "original").expect("sentinel");
    }
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[(
            "c1",
            "Bash",
            json!({ "command": "test \"$(cat sentinel)\" = original || exit 2; \
                (printf changed > sentinel) 2>/dev/null && echo wrote || echo refused" }),
        )]),
        text_response("done"),
    ]));
    let tools: Vec<Arc<dyn ToolHandler>> = vec![Arc::new(BashHandler::with_sandbox(Some(bwrap())))];
    let agent = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), tools);
    let mut config = child_agent_config();
    config.allowed_tools = vec!["Bash".into()];
    config.policy.max_iterations = 3;
    config.policy.max_tool_calls = 2;
    config.policy.allow_mutations = true;
    config.policy.allow_network = true;
    config.policy.roots = vec![Root::rw(&main_dir)];
    config.policy.sandbox = Some(crate::sandbox::SandboxSpec {
        ro: vec![main_dir],
        rw: vec![],
        network: false,
    });
    let mut request =
        AgentNodeRequest::for_call("coder", "probe".into(), &config, None).expect("agent request");
    request.bind_workspace(&dir);

    AgentExecutor::from_agent(Arc::new(agent))
        .execute("run_test", "n", NodeRequest::Agent(Box::new(request)))
        .await
        .expect("the probe ran to completion");

    let result = last_tool_result(&transport, 1);
    assert!(result.contains("refused"), "{result}");
    assert_eq!(
        std::fs::read_to_string(dir.join("sentinel")).expect("worktree sentinel"),
        "original"
    );
    assert_eq!(
        std::fs::read_to_string(main.path().join("sentinel")).expect("main sentinel"),
        "original"
    );
    println!("bwrap_executed: workspace_agent_bash");
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[tokio::test]
async fn workspace_bound_agent_bash_keeps_an_aliased_workspace_mount_read_only() {
    use crate::node::agent::AgentExecutor;
    use crate::node::{AgentNodeRequest, NodeExecutor, NodeRequest};

    let (_main, main) = worktree();
    let (_workspace, workspace) = worktree();
    let aliases = tmp();
    let alias = aliases.path().join("workspace");
    std::os::unix::fs::symlink(&workspace, &alias).expect("workspace alias");
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "Bash", json!({ "command": "true" }))]),
        text_response("done"),
    ]));
    let echo = Arc::new(Bwrap::at(Path::new("/bin/echo")).expect("echo is executable"));
    let tools: Vec<Arc<dyn ToolHandler>> = vec![Arc::new(BashHandler::with_sandbox(Some(echo)))];
    let agent = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), tools);
    let mut config = child_calling("Bash");
    config.policy.allow_mutations = true;
    config.policy.allow_network = true;
    config.policy.roots = vec![Root::rw(&main)];
    config.policy.sandbox = Some(crate::sandbox::SandboxSpec {
        ro: vec![main],
        rw: vec![],
        network: false,
    });
    let mut request = AgentNodeRequest::for_call("agent", "inspect mounts".into(), &config, None)
        .expect("agent request");
    request.bind_workspace(&alias);

    AgentExecutor::from_agent(Arc::new(agent))
        .execute("run_test", "n", NodeRequest::Agent(Box::new(request)))
        .await
        .expect("the probe ran to completion");

    let result = last_tool_result(&transport, 1);
    let writable = format!(" --bind {0} {0} ", workspace.display());
    let read_only = format!(" --ro-bind {0} {0} ", workspace.display());
    assert!(!result.contains(&writable), "{result}");
    assert!(result.contains(&read_only), "{result}");
}

/// Runs agent Bash under an echoing backend that prints the mounts it was asked for.
#[cfg(all(feature = "sandbox", target_os = "linux"))]
async fn mounts_bash_receives(
    main: PathBuf,
    bind: impl FnOnce(&mut crate::node::AgentNodeRequest),
) -> Result<String, String> {
    use crate::node::agent::AgentExecutor;
    use crate::node::{AgentNodeRequest, NodeExecutor, NodeRequest};

    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "Bash", json!({ "command": "true" }))]),
        text_response("done"),
    ]));
    let echo = Arc::new(Bwrap::at(Path::new("/bin/echo")).expect("echo is executable"));
    let tools: Vec<Arc<dyn ToolHandler>> = vec![Arc::new(BashHandler::with_sandbox(Some(echo)))];
    let agent = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), tools);
    let mut config = child_calling("Bash");
    config.policy.allow_mutations = true;
    config.policy.allow_network = true;
    config.policy.roots = vec![Root::rw(&main)];
    config.policy.sandbox = Some(crate::sandbox::SandboxSpec {
        ro: vec![main],
        rw: vec![],
        network: false,
    });
    let mut request = AgentNodeRequest::for_call("agent", "inspect mounts".into(), &config, None)
        .expect("agent request");
    bind(&mut request);

    AgentExecutor::from_agent(Arc::new(agent))
        .execute("run_test", "n", NodeRequest::Agent(Box::new(request)))
        .await
        .map_err(|error| format!("{error:?}"))?;
    Ok(last_tool_result(&transport, 1))
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
fn relink(link: &Path, target: &Path) {
    std::fs::remove_file(link).expect("remove link");
    std::os::unix::fs::symlink(target, link).expect("relink");
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
fn plant_sentinel(dir: &Path) -> PathBuf {
    let sentinel = dir.join("sentinel");
    std::fs::write(&sentinel, "original").expect("sentinel");
    sentinel
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[tokio::test]
async fn workspace_link_retargeted_after_binding_never_gets_a_writable_mount() {
    let (_main, main) = worktree();
    let (_first, first) = worktree();
    let (_second, second) = worktree();
    let sentinels = [plant_sentinel(&first), plant_sentinel(&second)];
    let links = tmp();
    let link = links.path().join("workspace");
    std::os::unix::fs::symlink(&first, &link).expect("workspace link");

    let result = mounts_bash_receives(main, |request| {
        request.bind_workspace(&link);
        relink(&link, &second);
    })
    .await
    .expect("the retargeted workspace stays read-only");

    for dir in [&first, &second] {
        let writable = format!(" --bind {0} {0} ", dir.display());
        assert!(!result.contains(&writable), "{result}");
    }
    let read_only = format!(" --ro-bind {0} {0} ", first.display());
    assert!(result.contains(&read_only), "{result}");
    for sentinel in sentinels {
        assert_eq!(
            std::fs::read_to_string(sentinel).expect("sentinel"),
            "original"
        );
    }
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[tokio::test]
async fn workspace_unresolvable_when_bound_is_refused_once_it_resolves_elsewhere() {
    let (_main, main) = worktree();
    let (_first, first) = worktree();
    let (_second, second) = worktree();
    let sentinels = [plant_sentinel(&first), plant_sentinel(&second)];
    let links = tmp();
    let link = links.path().join("workspace");
    std::os::unix::fs::symlink(&first, &link).expect("workspace link");

    let result = mounts_bash_receives(main, |request| {
        let gone = link.clone();
        with_action(
            Probe::RebaseWorkspace,
            &link,
            move || std::fs::remove_file(&gone).expect("drop the link at bind time"),
            || request.bind_workspace(&link),
        );
        std::os::unix::fs::symlink(&second, &link).expect("link appears later");
    })
    .await
    .expect_err("the moved workspace is refused");

    assert!(result.contains("SandboxUnavailable"), "{result}");
    assert!(result.contains("bound read-only"), "{result}");
    for sentinel in sentinels {
        assert_eq!(
            std::fs::read_to_string(sentinel).expect("sentinel"),
            "original"
        );
    }
}

// A workspace given outside an ro root but resolving inside it stays read-only
// for the file tools, so binding must keep the root as given.
#[tokio::test]
async fn bound_workspace_link_into_a_read_only_root_keeps_file_writes_denied() {
    use crate::node::AgentNodeRequest;
    use crate::tool::{EditHandler, WriteHandler};

    let tmp = tmp();
    let base = tmp.path().canonicalize().expect("canonical temp dir");
    let main = base.join("main");
    let protected = base.join("protected");
    let sub = protected.join("sub");
    std::fs::create_dir(&main).expect("main");
    std::fs::create_dir_all(&sub).expect("protected sub");
    let existing = sub.join("file.txt");
    std::fs::write(&existing, "original").expect("existing file");
    let link = base.join("link");
    std::os::unix::fs::symlink(&sub, &link).expect("workspace link");
    let mut config = child_agent_config();
    config.policy.roots = vec![Root::rw(&main), Root::ro(&protected)];
    config.policy.sandbox = Some(crate::sandbox::SandboxSpec {
        ro: vec![main, protected],
        rw: vec![],
        network: false,
    });
    let mut request =
        AgentNodeRequest::for_call("coder", "write".into(), &config, None).expect("agent request");

    request.bind_workspace(&link);

    let roots = request.policy.roots.clone();
    let write = WriteHandler
        .invoke(
            ToolInvocation::for_test_with_roots("write", &roots),
            json!({ "path": link.join("new.txt"), "content": "leaked" }),
        )
        .await;
    let edit = EditHandler
        .invoke(
            ToolInvocation::for_test_with_roots("edit", &roots),
            json!({
                "path": link.join("file.txt"),
                "old_string": "original",
                "new_string": "leaked",
            }),
        )
        .await;
    assert_read_only_root_denial(&write);
    assert_read_only_root_denial(&edit);
    assert!(!sub.join("new.txt").exists());
    assert_eq!(
        std::fs::read_to_string(&existing).expect("existing file"),
        "original"
    );
    assert_eq!(roots[0].path(), link.as_path());
}

// An unbound embed may list one ro mount by alias and by target; only a bound
// workspace that moved is refused, so the listed mounts still decide here.
#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[tokio::test]
async fn unbound_bash_with_an_ro_mount_listed_by_alias_and_target_keeps_its_rw_sibling() {
    let (_main, main) = worktree();
    let (_data, data) = worktree();
    let (_scratch, scratch) = worktree();
    let aliases = tmp();
    let alias = aliases.path().join("data");
    std::os::unix::fs::symlink(&data, &alias).expect("data alias");

    let result = mounts_bash_receives(main, |request| {
        request.policy.roots = vec![Root::rw(&alias), Root::rw(&scratch)];
        request.policy.sandbox = Some(crate::sandbox::SandboxSpec {
            ro: vec![alias.clone(), data.clone()],
            rw: vec![scratch.clone()],
            network: false,
        });
    })
    .await
    .expect("Bash runs with the listed mounts");

    let data_read_only = format!(" --ro-bind {0} {0} ", data.display());
    let data_writable = format!(" --bind {0} {0} ", data.display());
    let scratch_writable = format!(" --bind {0} {0} ", scratch.display());
    assert!(result.contains(&data_read_only), "{result}");
    assert!(!result.contains(&data_writable), "{result}");
    assert!(result.contains(&scratch_writable), "{result}");
}
