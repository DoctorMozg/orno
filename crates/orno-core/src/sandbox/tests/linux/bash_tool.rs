//! The `Bash` tool inside its sandbox.

use super::*;

#[tokio::test]
async fn bash_tool_writes_inside_rw_and_starts_in_the_first_root() {
    let rw = tmp();
    let root = rw.path().canonicalize().expect("canonical");
    let (handler, sandbox, roots) = bash_in(&root);

    let out = bash(
        &handler,
        &sandbox,
        &roots,
        json!({ "command": "pwd; echo hi > made" }),
    )
    .await
    .expect("runs");

    assert!(out.contains("exit_code: 0"), "{out}");
    assert!(
        out.contains(&root.display().to_string()),
        "starts in roots[0]: {out}"
    );
    assert_eq!(
        std::fs::read_to_string(root.join("made")).expect("written"),
        "hi\n"
    );
}

#[tokio::test]
async fn bash_tool_cannot_write_outside_rw() {
    let rw = tmp();
    let outside = tmp();
    let target = outside.path().join("nope");
    let (handler, sandbox, roots) = bash_in(&rw.path().canonicalize().expect("canonical"));

    let out = bash(
        &handler,
        &sandbox,
        &roots,
        json!({ "command": format!("echo x > {}", target.display()) }),
    )
    .await
    .expect("runs");

    assert!(!out.contains("exit_code: 0"), "{out}");
    assert!(!target.exists());
}

#[tokio::test]
async fn bash_tool_has_no_network_when_disabled() {
    let rw = tmp();
    let listener = TcpListener::bind("127.0.0.1:0").expect("listener");
    let port = listener.local_addr().expect("addr").port();
    let (handler, sandbox, roots) = bash_in(&rw.path().canonicalize().expect("canonical"));

    let out = bash(
        &handler,
        &sandbox,
        &roots,
        json!({ "command": format!("bash -c 'exec 3<>/dev/tcp/127.0.0.1/{port}'") }),
    )
    .await
    .expect("runs");

    assert!(!out.contains("exit_code: 0"), "{out}");
}

#[tokio::test]
async fn bash_tool_without_bwrap_is_denied_not_run_open() {
    let rw = tmp();
    let roots = vec![Root::rw(rw.path())];
    let sandbox = spec(&[], &[rw.path()], false);

    let err = bash(
        &BashHandler::default(),
        &sandbox,
        &roots,
        json!({ "command": "touch ran" }),
    )
    .await
    .expect_err("must be denied");

    assert!(matches!(err, ToolError::Denied { .. }), "{err:?}");
    assert!(!rw.path().join("ran").exists());
}

#[tokio::test]
async fn bash_tool_binds_roots_the_sandbox_omits_by_mode() {
    let ((_a, rw), (_b, ro)) = (canonical_tmp(), canonical_tmp());
    let roots = vec![Root::rw(&rw), Root::ro(&ro)];
    let handler = BashHandler::with_sandbox(Some(bwrap()));
    let sandbox = spec(&[], &[], false);
    let blocked = ro.join("x");
    let made = rw.join("y");

    let denied = bash(
        &handler,
        &sandbox,
        &roots,
        json!({ "command": format!("touch {}", blocked.display()) }),
    )
    .await
    .expect("runs");
    let allowed = bash(
        &handler,
        &sandbox,
        &roots,
        json!({ "command": format!("touch {}", made.display()) }),
    )
    .await
    .expect("runs");

    assert!(!denied.contains("exit_code: 0"), "{denied}");
    assert!(!blocked.exists(), "an ro root must not be writable");
    assert!(allowed.contains("exit_code: 0"), "{allowed}");
    assert!(made.exists(), "an rw root must be writable");
}

async fn touch(roots: &[Root], sandbox: &SandboxSpec, target: &Path) -> String {
    bash(
        &BashHandler::with_sandbox(Some(bwrap())),
        sandbox,
        roots,
        json!({ "command": format!("touch {}", target.display()) }),
    )
    .await
    .expect("runs")
}

#[tokio::test]
async fn bash_tool_ro_root_nested_in_an_rw_root_is_read_only() {
    let (_a, rw) = canonical_tmp();
    let nested = rw.join("vendor");
    std::fs::create_dir(&nested).expect("mkdir");
    let roots = vec![Root::rw(&rw), Root::ro(&nested)];
    let sandbox = spec(&[], &[], false);
    let (blocked, made) = (nested.join("x"), rw.join("x"));

    let denied = touch(&roots, &sandbox, &blocked).await;
    let allowed = touch(&roots, &sandbox, &made).await;

    assert!(!denied.contains("exit_code: 0"), "{denied}");
    assert!(
        !blocked.exists(),
        "the nested ro root is the most specific one"
    );
    assert!(allowed.contains("exit_code: 0"), "{allowed}");
    assert!(made.exists(), "the rw root around it stays writable");
}

#[tokio::test]
async fn bash_tool_listed_subpaths_keep_their_modes_inside_an_rw_root() {
    let (_a, w) = canonical_tmp();
    let (git, target) = (w.join(".git"), w.join("target"));
    for dir in [&git, &target] {
        std::fs::create_dir(dir).expect("mkdir");
    }
    let roots = vec![Root::rw(&w)];
    let sandbox = spec(&[&git], &[&target], false);
    let (in_git, other, in_target) = (git.join("x"), w.join("other"), target.join("x"));

    let git_out = touch(&roots, &sandbox, &in_git).await;
    let other_out = touch(&roots, &sandbox, &other).await;
    let target_out = touch(&roots, &sandbox, &in_target).await;

    assert!(!git_out.contains("exit_code: 0"), "{git_out}");
    assert!(!in_git.exists(), "a listed ro path stays read-only");
    assert!(!other_out.contains("exit_code: 0"), "{other_out}");
    assert!(!other.exists(), "only the listed rw paths are writable");
    assert!(target_out.contains("exit_code: 0"), "{target_out}");
    assert!(in_target.exists(), "a listed rw path is writable");
}

/// `/bin/echo` stands in for bwrap and prints the command line it was given.
fn echo_bwrap() -> BashHandler {
    BashHandler::with_sandbox(Some(Arc::new(
        Bwrap::at(Path::new("/bin/echo")).expect("echo exists"),
    )))
}

#[tokio::test]
async fn bash_tool_derived_root_binds_use_the_root_mode() {
    let ((_a, rw), (_b, ro)) = (canonical_tmp(), canonical_tmp());
    let roots = vec![Root::rw(&rw), Root::ro(&ro)];

    let out = bash(
        &echo_bwrap(),
        &spec(&[], &[], false),
        &roots,
        json!({ "command": "true" }),
    )
    .await
    .expect("runs");

    let read_only_mount = format!(" --ro-bind {0} {0} ", ro.display());
    let writable_mount = format!(" --bind {0} {0} ", rw.display());
    assert!(
        out.contains(&read_only_mount),
        "missing `{read_only_mount}`: {out}"
    );
    assert!(
        out.contains(&writable_mount),
        "missing `{writable_mount}`: {out}"
    );
    assert!(
        !out.contains(&format!(" --bind {0} {0} ", ro.display())),
        "{out}"
    );
}

#[tokio::test]
async fn bash_tool_root_listed_in_the_sandbox_keeps_its_sandbox_mount() {
    let ((_a, rw), (_b, ro)) = (canonical_tmp(), canonical_tmp());
    let roots = vec![Root::rw(&rw), Root::ro(&ro)];

    let out = bash(
        &echo_bwrap(),
        &spec(&[&rw], &[], false),
        &roots,
        json!({ "command": "true" }),
    )
    .await
    .expect("runs");

    assert!(
        out.contains(&format!(" --ro-bind {0} {0} ", rw.display())),
        "{out}"
    );
    assert!(
        !out.contains(&format!(" --bind {0} {0} ", rw.display())),
        "{out}"
    );
    assert!(
        out.contains(&format!(" --ro-bind {0} {0} ", ro.display())),
        "{out}"
    );
}

async fn echo_bash(roots: &[Root], sandbox: &SandboxSpec) -> String {
    bash(&echo_bwrap(), sandbox, roots, json!({ "command": "true" }))
        .await
        .expect("runs")
}

fn find(out: &str, flag: &str, path: &Path) -> Option<usize> {
    out.find(&format!(" {flag} {0} {0} ", path.display()))
}

#[tokio::test]
async fn bash_tool_binds_are_ordered_shallowest_first() {
    let (_a, w) = canonical_tmp();
    let vendor = w.join("vendor");
    let generated = vendor.join("gen");
    std::fs::create_dir_all(&generated).expect("mkdir");
    let roots = vec![Root::rw(&w), Root::rw(&generated), Root::ro(&vendor)];

    let out = echo_bash(&roots, &spec(&[], &[], false)).await;

    let pos = |flag: &str, path: &Path| {
        find(&out, flag, path)
            .unwrap_or_else(|| panic!("`{flag} {0} {0}` missing: {out}", path.display()))
    };
    let (outer, middle, inner) = (
        pos("--bind", &w),
        pos("--ro-bind", &vendor),
        pos("--bind", &generated),
    );
    assert!(outer < middle && middle < inner, "{out}");
}

#[tokio::test]
async fn bash_tool_rw_root_holding_listed_paths_is_mounted_read_only() {
    let (_a, w) = canonical_tmp();
    let (git, target) = (w.join(".git"), w.join("target"));
    for dir in [&git, &target] {
        std::fs::create_dir(dir).expect("mkdir");
    }

    let out = echo_bash(&[Root::rw(&w)], &spec(&[&git], &[&target], false)).await;

    let root_mount = find(&out, "--ro-bind", &w).unwrap_or_else(|| panic!("{out}"));
    assert!(find(&out, "--bind", &w).is_none(), "{out}");
    let git_mount = find(&out, "--ro-bind", &git).unwrap_or_else(|| panic!("{out}"));
    let target_mount = find(&out, "--bind", &target).unwrap_or_else(|| panic!("{out}"));
    assert!(root_mount < git_mount && root_mount < target_mount, "{out}");
}

#[tokio::test]
async fn bash_tool_ro_root_listed_rw_in_the_sandbox_stays_read_only() {
    let (_a, w) = canonical_tmp();
    let vendor = w.join("vendor");
    std::fs::create_dir(&vendor).expect("mkdir");
    let roots = vec![Root::rw(&w), Root::ro(&vendor)];

    let out = echo_bash(&roots, &spec(&[], &[&vendor], false)).await;

    assert!(find(&out, "--ro-bind", &vendor).is_some(), "{out}");
    assert!(find(&out, "--bind", &vendor).is_none(), "{out}");
    assert!(find(&out, "--ro-bind", &w).is_some(), "{out}");
}
