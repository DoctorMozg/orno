//! Paths checked against several roots.

use super::*;

fn dirs(n: usize) -> Vec<tempfile::TempDir> {
    (0..n)
        .map(|_| tempfile::TempDir::new().expect("create root"))
        .collect()
}

fn paths(dirs: &[tempfile::TempDir]) -> Vec<Root> {
    dirs.iter().map(|d| Root::rw(d.path())).collect()
}

#[test]
fn absolute_path_in_a_later_root_is_accepted() {
    let roots = dirs(2);
    let target = roots[1].path().join("f.txt");
    fs::write(&target, b"x").expect("seed");

    let resolved =
        resolve_in_roots(&paths(&roots), target.to_str().unwrap(), Access::Read).expect("ok");

    assert_eq!(resolved, target.canonicalize().unwrap());
}

#[test]
fn relative_path_resolves_against_the_first_root_only() {
    let roots = dirs(2);
    fs::write(roots[1].path().join("only-second.txt"), b"x").expect("seed");

    let resolved = resolve_in_roots(&paths(&roots), "only-second.txt", Access::Read).expect("ok");

    assert_eq!(
        resolved,
        roots[0]
            .path()
            .canonicalize()
            .unwrap()
            .join("only-second.txt"),
        "relative paths never fall through to roots[1]"
    );
}

#[test]
fn absolute_path_outside_every_root_is_denied_listing_the_roots() {
    let roots = dirs(2);
    let outside = tempfile::TempDir::new().expect("create outside");

    let err = resolve_in_roots(
        &paths(&roots),
        outside.path().to_str().unwrap(),
        Access::Read,
    )
    .expect_err("must reject");

    match err {
        ToolError::Denied { reason, .. } => {
            for root in &roots {
                assert!(
                    reason.contains(&root.path().display().to_string()),
                    "{reason}"
                );
            }
        },
        other => panic!("expected Denied, got {other:?}"),
    }
}

#[test]
fn dotdot_is_denied_even_when_the_prefix_is_a_later_root() {
    let roots = dirs(2);
    let sneaky = format!("{}/../x", roots[1].path().display());

    let err =
        resolve_in_roots(&paths(&roots), &sneaky, Access::Read).expect_err("must reject `..`");

    assert!(matches!(err, ToolError::Denied { ref reason, .. } if reason.contains("..")));
}

#[cfg(unix)]
#[test]
fn symlink_in_a_later_root_cannot_reach_outside_all_roots() {
    let roots = dirs(2);
    let outside = tempfile::TempDir::new().expect("create outside");
    fs::write(outside.path().join("s.txt"), b"x").expect("seed");
    let link = roots[1].path().join("link");
    std::os::unix::fs::symlink(outside.path(), &link).expect("symlink");

    let err = resolve_in_roots(
        &paths(&roots),
        link.join("s.txt").to_str().unwrap(),
        Access::Read,
    )
    .expect_err("symlink escape must be denied");

    assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
}

#[test]
fn empty_roots_deny_everything() {
    let err = resolve_in_roots(&[], "a.txt", Access::Read).expect_err("no roots, no access");
    assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
}
