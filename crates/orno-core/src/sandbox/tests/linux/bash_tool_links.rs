//! Links and renames that try to leave a `Bash` sandbox.

use super::*;

#[tokio::test]
async fn bash_tool_refuses_a_sandbox_rw_path_relinked_outside_its_writable_roots() {
    let (_a, w) = canonical_tmp();
    let sub = w.join("vendor/sub");
    std::fs::create_dir_all(&sub).expect("mkdir");
    let out = w.join("a/out");
    std::fs::create_dir_all(&out).expect("mkdir");
    // The parent, which holds `ro vendor`, relinks the child's listed rw path into it.
    std::fs::remove_dir(&out).expect("rmdir");
    std::os::unix::fs::symlink("../vendor/sub", &out).expect("symlink");
    let child_roots = vec![Root::rw(w.join("a"))];

    let err = bash(
        &BashHandler::with_sandbox(Some(bwrap())),
        &spec(&[&w.join("vendor")], &[&out], false),
        &child_roots,
        json!({ "command": "echo evil > out/evil" }),
    )
    .await
    .expect_err("the call must be refused");

    assert!(
        matches!(
            err,
            ToolError::Denied {
                code: ToolDenialCode::SandboxUnavailable,
                ..
            }
        ),
        "{err:?}"
    );
    assert!(
        !sub.join("evil").exists(),
        "the child wrote into the parent's ro root"
    );
}

#[tokio::test]
async fn bash_tool_cannot_replace_an_ro_root_link_in_an_rw_root() {
    let (_a, w) = canonical_tmp();
    std::fs::create_dir(w.join("real_vendor")).expect("mkdir");
    let vendor = w.join("vendor");
    std::os::unix::fs::symlink("real_vendor", &vendor).expect("symlink");
    let roots = vec![Root::rw(&w), Root::ro(&vendor)];
    let script = format!("rm {0}; mkdir {0}; echo x > {0}/f", vendor.display());

    let err = bash(
        &BashHandler::with_sandbox(Some(bwrap())),
        &spec(&[], &[], false),
        &roots,
        json!({ "command": script }),
    )
    .await
    .expect_err("the call must be refused");

    assert!(
        matches!(
            err,
            ToolError::Denied {
                code: ToolDenialCode::SandboxUnavailable,
                ..
            }
        ),
        "{err:?}"
    );
    let meta = std::fs::symlink_metadata(&vendor).expect("link kept");
    assert!(meta.file_type().is_symlink(), "the link was replaced");
    assert!(!vendor.join("f").exists() && !w.join("real_vendor/f").exists());
}

#[tokio::test]
async fn bash_tool_cannot_rename_a_parent_of_a_nested_ro_root() {
    let (_a, w) = canonical_tmp();
    let vendor = w.join("a/vendor");
    std::fs::create_dir_all(&vendor).expect("mkdir");
    std::fs::write(vendor.join("lib.rs"), "orig").expect("write");
    let roots = vec![Root::rw(&w), Root::ro(&vendor)];
    let handler = BashHandler::with_sandbox(Some(bwrap()));
    let sandbox = spec(&[], &[], false);
    let attack = "mv a b && mkdir -p a/vendor && echo evil > a/vendor/lib.rs";

    let moved = bash(&handler, &sandbox, &roots, json!({ "command": attack }))
        .await
        .expect("runs");
    let touched = bash(
        &handler,
        &sandbox,
        &roots,
        json!({ "command": "touch a/ok" }),
    )
    .await
    .expect("runs");

    assert!(!moved.contains("exit_code: 0"), "{moved}");
    assert_eq!(
        std::fs::read_to_string(vendor.join("lib.rs")).expect("read"),
        "orig"
    );
    assert!(
        !w.join("b").exists(),
        "the parent of the ro root was renamed"
    );
    assert!(touched.contains("exit_code: 0"), "{touched}");
    assert!(w.join("a/ok").exists(), "the pinned parent stays writable");
}

#[rstest]
#[case::vendor_in_the_inner_mount("x/y/vendor")]
#[case::vendor_below_the_inner_mount("x/y/z/vendor")]
#[tokio::test]
async fn bash_tool_cannot_rename_a_parent_of_a_nested_rw_root(#[case] vendor: &str) {
    let (_a, w) = canonical_tmp();
    let lib = w.join(vendor).join("lib.rs");
    std::fs::create_dir_all(w.join(vendor)).expect("mkdir");
    std::fs::write(&lib, "orig").expect("write");
    let roots = vec![
        Root::rw(&w),
        Root::rw(w.join("x/y")),
        Root::ro(w.join(vendor)),
    ];
    let attack = format!("mv x q && mkdir -p {vendor} && echo evil > {vendor}/lib.rs");

    let out = bash(
        &BashHandler::with_sandbox(Some(bwrap())),
        &spec(&[], &[], false),
        &roots,
        json!({ "command": attack }),
    )
    .await
    .expect("runs");

    assert!(!out.contains("exit_code: 0"), "{out}");
    assert_eq!(std::fs::read_to_string(&lib).expect("read"), "orig");
    assert!(
        !w.join("q").exists(),
        "a parent of the nested rw root was renamed"
    );
}

async fn write_file(roots: &[Root], target: &Path) -> Result<String, ToolError> {
    let args = json!({ "path": target.display().to_string(), "content": "evil" });
    WriteHandler
        .invoke(ToolInvocation::for_test_with_roots("w1", roots), args)
        .await
}

fn assert_read_only_root(got: &Result<String, ToolError>) {
    assert!(
        matches!(
            got,
            Err(ToolError::Denied {
                code: ToolDenialCode::ReadOnlyRoot,
                ..
            })
        ),
        "{got:?}"
    );
}

#[tokio::test]
async fn bash_tool_cannot_retarget_a_nested_rw_root_into_an_ro_root() {
    let (_a, w) = canonical_tmp();
    for dir in ["vendor/sub", "a/gen"] {
        std::fs::create_dir_all(w.join(dir)).expect("mkdir");
    }
    let roots = vec![
        Root::rw(&w),
        Root::ro(w.join("vendor")),
        Root::rw(w.join("a/gen")),
    ];
    let handler = BashHandler::with_sandbox(Some(bwrap()));
    let sandbox = spec(&[], &[], false);
    let sub = w.join("vendor/sub");
    let attack = format!("mv a a_old && mkdir a && ln -s {} a/gen", sub.display());
    let (evil, evil2) = (sub.join("evil.rs"), sub.join("evil2"));

    let moved = bash(&handler, &sandbox, &roots, json!({ "command": attack }))
        .await
        .expect("runs");
    let written = write_file(&roots, &evil).await;
    let echoed = bash(
        &handler,
        &sandbox,
        &roots,
        json!({ "command": format!("echo x > {}", evil2.display()) }),
    )
    .await
    .expect("runs");

    assert!(
        moved.contains("exit_code: 0"),
        "the setup must run: {moved}"
    );
    assert_read_only_root(&written);
    assert!(!echoed.contains("exit_code: 0"), "{echoed}");
    assert!(!evil.exists() && !evil2.exists(), "the ro root was written");
}

#[tokio::test]
async fn bash_tool_cannot_relink_an_unbound_nested_rw_root_into_an_ro_root() {
    let (_a, w) = canonical_tmp();
    for dir in ["vendor/sub", "target/gen"] {
        std::fs::create_dir_all(w.join(dir)).expect("mkdir");
    }
    let roots = vec![
        Root::rw(&w),
        Root::ro(w.join("vendor")),
        Root::rw(w.join("target/gen")),
    ];
    let sandbox = spec(&[], &[&w.join("target")], false);
    let evil = w.join("vendor/sub/evil.rs");

    let relinked = bash(
        &BashHandler::with_sandbox(Some(bwrap())),
        &sandbox,
        &roots,
        json!({ "command": "rm -rf target/gen && ln -s ../vendor/sub target/gen" }),
    )
    .await
    .expect("runs");
    let written = write_file(&roots, &evil).await;

    assert!(
        relinked.contains("exit_code: 0"),
        "the setup must run: {relinked}"
    );
    assert_read_only_root(&written);
    assert!(!evil.exists(), "the ro root was written");
}

// `rw` path `w/alias -> w/vendor/sub`, as listed and as `prepare` without roots resolves it.
#[rstest]
#[case::listed_alias(false)]
#[case::prepared_without_roots(true)]
#[tokio::test]
async fn bash_tool_refuses_a_sandbox_rw_path_aliasing_into_an_ro_root(#[case] prepared: bool) {
    let (_a, w) = canonical_tmp();
    std::fs::create_dir_all(w.join("vendor/sub")).expect("mkdir");
    let alias = w.join("alias");
    std::os::unix::fs::symlink(w.join("vendor/sub"), &alias).expect("symlink");
    let roots = vec![Root::rw(&w), Root::ro(w.join("vendor"))];
    let mut sandbox = spec(&[], &[&alias], false);
    if prepared {
        let site = SandboxSite {
            spec: &mut sandbox,
            roots: None,
        };
        prepare([site], &w, Bwrap::locate).expect("prepares without roots");
        assert_eq!(sandbox.rw, vec![w.join("vendor/sub")]);
    }
    let evil = w.join("vendor/sub/evil");

    let got = bash(
        &BashHandler::with_sandbox(Some(bwrap())),
        &sandbox,
        &roots,
        json!({ "command": format!("echo x > {}", evil.display()) }),
    )
    .await;

    match got {
        Err(ToolError::Denied {
            code: ToolDenialCode::SandboxUnavailable,
            reason,
        }) => assert!(reason.contains("`ro` root"), "{reason}"),
        other => panic!("expected sandbox_unavailable, got {other:?}"),
    }
    assert!(!evil.exists(), "the ro root was written");
}

// Code-built specs that skipped `prepare`: lexically deeper than the `ro` root, so a
// depth-sorted writable bind would land on top of it.
#[rstest]
#[case::dotdot_rw_root(true)]
#[case::dotdot_sandbox_rw_path(false)]
#[tokio::test]
async fn bash_tool_refuses_dotdot_roots_and_sandbox_paths(#[case] in_root: bool) {
    let (_a, w) = canonical_tmp();
    for dir in ["vendor/src", "vendor/x", "build"] {
        std::fs::create_dir_all(w.join(dir)).expect("mkdir");
    }
    let mut roots = vec![Root::rw(&w), Root::ro(w.join("vendor"))];
    let sandbox = if in_root {
        roots.push(Root::rw(w.join("build/../vendor/src")));
        spec(&[], &[], false)
    } else {
        spec(&[], &[&w.join("vendor/x/../..")], false)
    };
    let evil = w.join("vendor/src/evil");

    let got = bash(
        &BashHandler::with_sandbox(Some(bwrap())),
        &sandbox,
        &roots,
        json!({ "command": format!("touch {}", evil.display()) }),
    )
    .await;

    match got {
        Err(ToolError::Denied {
            code: ToolDenialCode::SandboxUnavailable,
            reason,
        }) => assert!(reason.contains("`..`"), "{reason}"),
        other => panic!("expected sandbox_unavailable, got {other:?}"),
    }
    assert!(!evil.exists(), "the ro root was written");
}
