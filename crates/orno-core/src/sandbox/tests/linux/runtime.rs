//! Filesystem probes that must not block the runtime.

use super::*;

#[rstest]
#[case::root(Probe::BashRoot)]
#[case::writable_mount(Probe::BashRwMount)]
#[case::root_symlink_metadata(Probe::BashRootMetadata)]
#[case::root_symlink_parent(Probe::BashLinkParent)]
#[case::default_cwd(Probe::BashCwdFallback)]
#[case::private_default_cwd(Probe::BashPrivateCwdFallback)]
#[case::wrapper_cwd(Probe::BwrapCwd)]
#[case::wrapper_system_metadata(Probe::BwrapSystemMetadata)]
#[case::wrapper_system_read_link(Probe::BwrapSystemReadLink)]
#[case::wrapper_network_dir(Probe::BwrapNetworkDir)]
#[tokio::test(flavor = "current_thread")]
async fn bash_sandbox_leaves_the_runtime_free_during_fs_probes(#[case] probe: Probe) {
    use crate::middleware::{ResolvedMiddleware, privacy::PiiSettings};

    if probe == Probe::BwrapSystemReadLink && !bwrap::has_system_symlink() {
        return;
    }

    let (_dir, fixture) = canonical_tmp();
    let root = fixture.join("writable");
    let target = fixture.join("target");
    let link = fixture.join("link");
    std::fs::create_dir(&root).expect("writable directory");
    std::fs::create_dir(&target).expect("read-only directory");
    std::os::unix::fs::symlink(&target, &link).expect("read-only directory link");
    let (handler, mut sandbox, _) = bash_in(&root);
    let mut roots = vec![Root::rw(&root), Root::ro(&link)];
    let uses_fallback_cwd = matches!(
        probe,
        Probe::BashCwdFallback | Probe::BashPrivateCwdFallback
    );
    if uses_fallback_cwd {
        roots.clear();
        sandbox.ro.push(here());
    }
    sandbox.network = probe == Probe::BwrapNetworkDir;
    let policy = ResolvedMiddleware {
        pii: Some(PiiSettings::default()),
        ..ResolvedMiddleware::default()
    };
    let inv = ToolInvocation {
        sandbox: Some(&sandbox),
        middleware: (probe == Probe::BashPrivateCwdFallback).then_some(&policy),
        ..ToolInvocation::for_test_with_roots("c1", &roots)
    };
    let path = match probe {
        Probe::BashRootMetadata => &link,
        Probe::BashLinkParent => &fixture,
        _ => &root,
    };
    let result = with_heartbeat(
        probe,
        path,
        handler.invoke_output(inv, json!({ "command": "printf confined" }), 2048),
    )
    .await
    .expect("Bash ran in bubblewrap")
    .text;

    assert!(result.contains("exit_code: 0"), "{result}");
    assert!(result.contains("confined"), "{result}");
}

#[rstest]
#[case::cwd(Probe::BwrapCwd)]
#[case::default_cwd(Probe::ShellCwdFallback)]
#[case::system_metadata(Probe::BwrapSystemMetadata)]
#[case::system_read_link(Probe::BwrapSystemReadLink)]
#[case::network_dir(Probe::BwrapNetworkDir)]
#[tokio::test(flavor = "current_thread")]
async fn shell_sandbox_leaves_the_runtime_free_during_fs_probes(
    #[case] probe: Probe,
    #[values(false, true)] via_command_tool: bool,
) {
    use crate::tool::CommandToolHandler;

    if probe == Probe::BwrapSystemReadLink && !bwrap::has_system_symlink() {
        return;
    }

    let (_dir, fixture) = canonical_tmp();
    let shell = ShellExecutor::default().with_sandbox(Some(bwrap()));
    let uses_fallback_cwd = probe == Probe::ShellCwdFallback;
    let network = probe == Probe::BwrapNetworkDir;
    let mut sandbox = spec(&[&fixture], &[], network);
    if uses_fallback_cwd {
        sandbox.ro.push(here());
    }
    let workspace = (!uses_fallback_cwd).then_some(fixture.as_path());
    if via_command_tool {
        let command = serde_json::from_value(json!({
            "argv": ["sh", "-c", "printf confined"],
            "sandbox": sandbox,
            "tool": {"description": "heartbeat command", "effect": "read_only"},
        }))
        .expect("valid command tool spec");
        let handler = CommandToolHandler::new("heartbeat", &command, shell)
            .expect("valid command tool")
            .expect("tool declared");
        let inv = ToolInvocation {
            workspace,
            ..ToolInvocation::for_test("c1")
        };
        let result = with_heartbeat(probe, &fixture, handler.invoke(inv, json!({})))
            .await
            .expect("command tool ran in bubblewrap");
        assert_eq!(result.trim(), "exit_code: 0\nstdout:\nconfined");
    } else {
        let request = ShellNodeRequest {
            command: "sh".into(),
            args: vec!["-c".into(), "printf confined".into()],
            stdin: None,
            env: BTreeMap::new(),
            timeout: None,
            sandbox: Some(sandbox),
            cwd: workspace.map(Path::to_path_buf),
        };
        let result = with_heartbeat(
            probe,
            &fixture,
            shell.run_shell("run_test", "shell#1", request),
        )
        .await
        .expect("shell ran in bubblewrap");
        assert_eq!(result.exit_code, Some(0));
        assert_eq!(result.stdout, "confined");
    }
}
