//! Paths a sandbox accepts and how they resolve.

use super::*;

fn problems(sandbox: &SandboxSpec) -> Vec<String> {
    let mut errors = Vec::new();
    sandbox.check("sandbox", &mut errors);
    errors
}

#[rstest]
#[case::empty("", "is empty")]
#[case::parent_dir("/work/../etc", "`..`")]
#[case::relative_parent_dir("../x", "`..`")]
#[case::root("/", "file system root")]
#[case::nul("/a\0b", "NUL")]
fn check_rejects_unusable_paths(#[case] path: &str, #[case] expected: &str) {
    for sandbox in [
        spec(&[Path::new(path)], &[], false),
        spec(&[], &[Path::new(path)], false),
    ] {
        let errors = problems(&sandbox);
        assert!(
            errors.iter().any(|e| e.contains(expected)),
            "`{path}` should be refused for `{expected}`: {errors:?}",
        );
    }
}

#[rstest]
#[case::absolute("/work/repo")]
#[case::relative("repo/out")]
#[case::dot_prefixed("./repo")]
fn check_accepts_plain_paths(#[case] path: &str) {
    assert!(problems(&spec(&[Path::new(path)], &[Path::new(path)], true)).is_empty());
}

#[test]
fn rw_within_needs_absolute_paths_under_a_root() {
    let roots = [PathBuf::from("/work")];
    let within = |rw: &str| spec(&[], &[Path::new(rw)], false).rw_within(&roots);
    assert!(within("/work/out"));
    assert!(within("/work"));
    assert!(
        !within("/workshop"),
        "a sibling sharing a prefix is outside"
    );
    assert!(!within("/etc"));
    assert!(!within("out"), "a relative path has no location yet");
    assert!(
        spec(&[], &[], true).rw_within(&roots),
        "no rw paths: nothing to escape"
    );
}

#[test]
fn resolve_anchors_relative_paths_at_the_base() {
    let base = tmp();
    std::fs::create_dir(base.path().join("out")).expect("mkdir");
    let mut sandbox = spec(&[], &[Path::new("out")], false);

    sandbox.resolve(base.path()).expect("resolves");

    let expected = base.path().join("out").canonicalize().expect("canonical");
    assert_eq!(sandbox.rw, vec![expected]);
}

#[test]
fn resolve_names_a_missing_path() {
    let base = tmp();
    let mut sandbox = spec(&[Path::new("absent")], &[], false);

    let err = sandbox.resolve(base.path()).expect_err("must fail");

    assert!(
        matches!(&err, SandboxError::InvalidPath { field: "ro", path, .. } if path == "absent"),
        "{err:?}",
    );
}

#[test]
fn resolve_rejects_parent_dir_before_touching_the_disk() {
    let base = tmp();
    let mut sandbox = spec(&[], &[Path::new("a/../b")], false);

    let err = sandbox.resolve(base.path()).expect_err("must fail");

    assert!(
        matches!(&err, SandboxError::InvalidPath { reason, .. } if reason.contains("..")),
        "{err:?}",
    );
}
