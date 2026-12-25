//! The `bwrap` arguments built for a request.

use super::*;
use crate::sandbox::bwrap::sandbox_args;

#[test]
fn argv_layout_is_minimal_and_ordered() {
    let rw = tmp();
    let ro = tmp();
    let sandbox = spec(&[ro.path()], &[rw.path()], false);

    let args = sandbox_args(&sandbox, rw.path()).expect("builds");
    let args: Vec<&OsStr> = args.iter().map(AsRef::as_ref).collect();

    assert_eq!(
        args[..3],
        ["--die-with-parent", "--new-session", "--unshare-all"]
    );
    assert!(!args.contains(&OsStr::new("--share-net")));
    let pos = |flag: &str, path: &Path| {
        args.windows(3)
            .position(|w| w[0] == flag && w[1] == path && w[2] == path)
            .unwrap_or_else(|| panic!("`{flag} {0} {0}` missing", path.display()))
    };
    let ro_mount = pos("--ro-bind", ro.path());
    let writable_mount = pos("--bind", rw.path());
    let tmpfs_at = args.iter().position(|a| *a == "--tmpfs").expect("tmpfs");
    assert!(
        tmpfs_at < ro_mount && ro_mount < writable_mount,
        "user mounts come after /tmp"
    );
    assert_eq!(args[args.len() - 2], "--chdir");
    assert_eq!(args[args.len() - 1], rw.path());
    assert!(args.windows(3).any(|w| w == ["--ro-bind", "/usr", "/usr"]));
}

/// Index of the `flag path path` triple in `args`.
fn mount_at(args: &[std::ffi::OsString], flag: &str, path: &Path) -> Option<usize> {
    args.windows(3)
        .position(|w| w[0] == flag && w[1] == path.as_os_str() && w[2] == path.as_os_str())
}

#[test]
fn argv_mounts_deeper_paths_after_shallower_ones() {
    let (_d, w) = canonical_tmp();
    let vendor = w.join("vendor");
    let generated = vendor.join("gen");
    std::fs::create_dir_all(&generated).expect("mkdir");

    let args = sandbox_args(&spec(&[&vendor], &[&w, &generated], false), &w).expect("builds");

    let pos = |flag: &str, path: &Path| {
        mount_at(&args, flag, path)
            .unwrap_or_else(|| panic!("`{flag} {0} {0}` missing", path.display()))
    };
    let (outer, middle, inner) = (
        pos("--bind", &w),
        pos("--ro-bind", &vendor),
        pos("--bind", &generated),
    );
    assert!(outer < middle && middle < inner, "{args:?}");
}

#[test]
fn argv_mounts_a_path_listed_both_ro_and_rw_read_only() {
    let (_d, d) = canonical_tmp();

    let args = sandbox_args(&spec(&[&d], &[&d], false), &d).expect("builds");

    assert!(mount_at(&args, "--ro-bind", &d).is_some(), "{args:?}");
    assert!(mount_at(&args, "--bind", &d).is_none(), "{args:?}");
}

#[test]
fn argv_pins_the_directories_between_a_writable_mount_and_a_nested_ro_path() {
    let (_d, w) = canonical_tmp();
    let (a, vendor) = (w.join("a"), w.join("a/vendor"));
    std::fs::create_dir_all(&vendor).expect("mkdir");

    let args = sandbox_args(&spec(&[&vendor], &[&w], false), &w).expect("builds");

    let pos = |flag: &str, path: &Path| {
        mount_at(&args, flag, path)
            .unwrap_or_else(|| panic!("`{flag} {0} {0}` missing: {args:?}", path.display()))
    };
    let (outer, pin, inner) = (
        pos("--bind", &w),
        pos("--bind", &a),
        pos("--ro-bind", &vendor),
    );
    assert!(outer < pin && pin < inner, "{args:?}");
}

#[rstest]
#[case::vendor_in_the_inner_mount("x/y/vendor", &["x"])]
#[case::vendor_below_the_inner_mount("x/y/z/vendor", &["x", "x/y/z"])]
fn argv_pins_parents_across_nested_writable_mounts(#[case] vendor: &str, #[case] pinned: &[&str]) {
    let (_d, w) = canonical_tmp();
    let (inner_rw, vendor) = (w.join("x/y"), w.join(vendor));
    std::fs::create_dir_all(&vendor).expect("mkdir");

    let args = sandbox_args(&spec(&[&vendor], &[&w, &inner_rw], false), &w).expect("builds");

    let pos = |flag: &str, path: &Path| {
        mount_at(&args, flag, path)
            .unwrap_or_else(|| panic!("`{flag} {0} {0}` missing: {args:?}", path.display()))
    };
    let (outer, ro) = (pos("--bind", &w), pos("--ro-bind", &vendor));
    for dir in pinned {
        let pin = pos("--bind", &w.join(dir));
        assert!(outer < pin && pin < ro, "{dir}: {args:?}");
    }
    let inner = pos("--bind", &inner_rw);
    assert!(outer < inner && inner < ro, "{args:?}");
    let inner_binds = args
        .windows(3)
        .filter(|w| w[1] == inner_rw.as_os_str() && w[2] == inner_rw.as_os_str())
        .count();
    assert_eq!(
        inner_binds, 1,
        "a listed mount is not pinned again: {args:?}"
    );
}

#[test]
fn argv_pins_nothing_writable_under_a_read_only_mount() {
    let (_d, w) = canonical_tmp();
    let (x, y, z) = (w.join("x"), w.join("x/y"), w.join("x/y/z"));
    std::fs::create_dir_all(&z).expect("mkdir");

    let args = sandbox_args(&spec(&[&x, &z], &[&w], false), &w).expect("builds");

    assert!(mount_at(&args, "--bind", &y).is_none(), "{args:?}");
    assert!(mount_at(&args, "--bind", &x).is_none(), "{args:?}");
    assert!(mount_at(&args, "--ro-bind", &z).is_some(), "{args:?}");
}

#[test]
fn share_net_only_when_network_is_on() {
    let dir = tmp();
    let on = sandbox_args(&spec(&[], &[dir.path()], true), dir.path()).expect("builds");
    let off = sandbox_args(&spec(&[], &[dir.path()], false), dir.path()).expect("builds");

    assert!(on.iter().any(|a| a == "--share-net"));
    assert!(!off.iter().any(|a| a == "--share-net"));
}

#[test]
fn workdir_outside_every_mount_is_refused() {
    let mounted = tmp();
    let other = tmp();

    let err =
        sandbox_args(&spec(&[], &[mounted.path()], false), other.path()).expect_err("must fail");

    assert!(
        matches!(err, SandboxError::WorkdirNotMounted { .. }),
        "{err:?}"
    );
}

#[test]
fn wrap_refuses_an_unresolved_relative_path() {
    let dir = tmp();
    let sandbox = spec(&[], &[Path::new("rel")], false);

    let err = sandbox_args(&sandbox, dir.path()).expect_err("must fail");

    assert!(
        matches!(err, SandboxError::InvalidPath { field: "rw", .. }),
        "{err:?}"
    );
}

#[test]
fn secrets_in_env_never_reach_the_command_line() {
    let dir = tmp();
    let sandbox = spec(&[], &[dir.path()], false);
    let mut cmd = bwrap()
        .wrap(&sandbox, dir.path(), "env", &[])
        .expect("wraps");
    cmd.env("API_TOKEN", "s3cret-value");

    let argv: Vec<_> = cmd.as_std().get_args().collect();

    assert!(argv.iter().all(|a| !a.to_string_lossy().contains("s3cret")));
    let env: Vec<_> = cmd.as_std().get_envs().collect();
    assert!(env.iter().any(|(k, _)| *k == "API_TOKEN"));
}

#[test]
fn sandbox_args_refuse_a_dotdot_path_before_ordering_binds() {
    let (_a, w) = canonical_tmp();
    let sandbox = spec(&[&w.join("vendor")], &[&w.join("vendor/x/../..")], false);

    let err = bwrap()
        .wrap(&sandbox, &w, "/bin/true", &[])
        .expect_err("a `..` path must not reach bwrap");

    assert!(
        matches!(&err, SandboxError::InvalidPath { field: "rw", reason, .. } if reason.contains("`..`")),
        "{err:?}"
    );
}
