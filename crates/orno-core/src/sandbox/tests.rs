//! Sandbox rules and, on Linux, real bubblewrap runs. The bwrap tests
//! require `bwrap` and fail without it; a skipped sandbox test would pass
//! while nothing is confined.

use std::path::PathBuf;

use rstest::rstest;
use tempfile::TempDir;

#[cfg(feature = "sandbox")]
use super::bwrap::sandbox_args;
use super::*;

fn spec(ro: &[&Path], rw: &[&Path], network: bool) -> SandboxSpec {
    SandboxSpec {
        ro: ro.iter().map(|p| p.to_path_buf()).collect(),
        rw: rw.iter().map(|p| p.to_path_buf()).collect(),
        network,
    }
}

fn tmp() -> TempDir {
    tempfile::tempdir().expect("tempdir")
}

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

#[test]
fn prepare_without_sandboxes_never_looks_for_bwrap() {
    let located = prepare(
        Vec::new(),
        Path::new("."),
        || -> Result<Bwrap, SandboxError> {
            panic!("bwrap must not be looked up when no sandbox is configured")
        },
    )
    .expect("nothing to prepare");

    assert!(located.is_none());
}

// A build without the `sandbox` feature must refuse any sandbox rather than run the child unconfined.
#[cfg(not(feature = "sandbox"))]
#[rstest]
#[case::one_site(1)]
#[case::two_sites(2)]
fn without_the_feature_prepare_refuses_any_configured_sandbox(#[case] count: usize) {
    let mut specs: Vec<SandboxSpec> = (0..count)
        .map(|_| spec(&[], &[Path::new("/work")], false))
        .collect();
    let sites = specs
        .iter_mut()
        .map(|spec| SandboxSite { spec, roots: None });

    let err = prepare(sites, Path::new("."), || -> Result<Bwrap, SandboxError> {
        panic!("bwrap must not be looked up without the `sandbox` feature")
    })
    .expect_err("must refuse");

    assert!(matches!(err, SandboxError::FeatureDisabled), "{err:?}");
    let message = err.to_string();
    assert!(message.contains("`sandbox` cargo feature"), "{message}");
    // Installing bubblewrap cannot fix a build that left the feature out.
    assert!(!message.contains("install bubblewrap"), "{message}");
}

// `/bin/sh` exists, so a refusal here proves no lookup happened first.
#[cfg(not(feature = "sandbox"))]
#[test]
fn without_the_feature_bwrap_constructors_refuse() {
    let located = Bwrap::locate();
    assert!(
        matches!(located, Err(SandboxError::FeatureDisabled)),
        "{located:?}"
    );
    let located_in = Bwrap::locate_in(Some(std::ffi::OsStr::new("/usr/bin:/bin")));
    assert!(
        matches!(located_in, Err(SandboxError::FeatureDisabled)),
        "{located_in:?}"
    );
    let at = Bwrap::at(Path::new("/bin/sh"));
    assert!(matches!(at, Err(SandboxError::FeatureDisabled)), "{at:?}");
}

// Kept in the default build so the message contract is checked on every `cargo test`.
#[test]
fn feature_disabled_names_the_cargo_feature_not_bubblewrap() {
    let message = SandboxError::FeatureDisabled.to_string();

    assert!(message.contains("`sandbox` cargo feature"), "{message}");
    assert!(!message.contains("install bubblewrap"), "{message}");
}

// Feature on but binary missing is a different cause, and installing bubblewrap does fix it.
#[test]
fn bwrap_not_found_still_tells_the_user_to_install_bubblewrap() {
    let err = SandboxError::BwrapNotFound {
        searched: "PATH".to_string(),
    };

    assert!(err.to_string().contains("install bubblewrap"), "{err}");
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[test]
fn prepare_rejects_an_rw_symlink_that_leaves_the_roots() {
    let root = tmp();
    let elsewhere = tmp();
    let link = root.path().join("link");
    #[cfg(unix)]
    std::os::unix::fs::symlink(elsewhere.path(), &link).expect("symlink");
    let mut sandbox = spec(&[], &[&link], false);
    let roots = [Root::rw(root.path())];
    let site = SandboxSite {
        spec: &mut sandbox,
        roots: Some(&roots),
    };

    let err = prepare([site], root.path(), || Ok(fake_bwrap())).expect_err("must fail");

    assert!(
        matches!(err, SandboxError::RwOutsideRoots { .. }),
        "{err:?}"
    );
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[test]
fn prepare_resolves_every_site_and_returns_bwrap() {
    let base = tmp();
    std::fs::create_dir(base.path().join("a")).expect("mkdir");
    let mut one = spec(&[Path::new("a")], &[], false);
    let mut two = spec(&[], &[Path::new("a")], true);
    let sites = [
        SandboxSite {
            spec: &mut one,
            roots: None,
        },
        SandboxSite {
            spec: &mut two,
            roots: None,
        },
    ];

    let bwrap = prepare(sites, base.path(), || Ok(fake_bwrap())).expect("prepares");

    assert!(bwrap.is_some());
    assert!(one.ro[0].is_absolute() && two.rw[0].is_absolute());
}

// `root` holds `vendor/sub` and `src`; roots `[rw root, ro root/vendor]`; `rw` is a symlink `root/alias -> root/<target>`.
#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[rstest]
#[case::alias_equal_to_the_ro_root("vendor", true)]
#[case::alias_under_the_ro_root("vendor/sub", true)]
#[case::alias_containing_the_ro_root("", true)]
#[case::alias_beside_the_ro_root("src", false)]
fn prepare_rejects_an_rw_symlink_into_an_ro_root(#[case] target: &str, #[case] refused: bool) {
    let root = tmp();
    for dir in ["vendor/sub", "src"] {
        std::fs::create_dir_all(root.path().join(dir)).expect("mkdir");
    }
    let alias = root.path().join("alias");
    #[cfg(unix)]
    std::os::unix::fs::symlink(at(root.path(), target), &alias).expect("symlink");
    let mut sandbox = spec(&[], &[&alias], false);
    let roots = [Root::rw(root.path()), Root::ro(root.path().join("vendor"))];
    let site = SandboxSite {
        spec: &mut sandbox,
        roots: Some(&roots),
    };

    let got = prepare([site], root.path(), || Ok(fake_bwrap()));

    match got {
        Err(SandboxError::InvalidPath { field, reason, .. }) if refused => {
            assert_eq!(field, "rw");
            assert!(reason.contains("`ro` root"), "{reason}");
        },
        Ok(_) if !refused => {},
        other => panic!("target {target:?}: expected refused={refused}, got {other:?}"),
    }
}

/// `w` itself for `""`, else `w/<rel>`.
fn at(w: &Path, rel: &str) -> PathBuf {
    if rel.is_empty() {
        w.to_path_buf()
    } else {
        w.join(rel)
    }
}

fn all_at(w: &Path, rels: &[&str]) -> Vec<PathBuf> {
    rels.iter().map(|rel| at(w, rel)).collect()
}

// Paths are relative to a canonical temp dir `w` holding `sub`, `sub/.git`, `.git` and `target`.
#[rstest]
#[case::rw_root_unlisted(&[("", RootMode::Rw)], &[], &[], &[], &[""])]
#[case::ro_root_unlisted(&[("", RootMode::Rw), ("sub", RootMode::Ro)], &[], &[], &["sub"], &[""])]
#[case::rw_root_equal_to_a_listed_ro_path(&[("", RootMode::Rw)], &[""], &[], &[], &[])]
#[case::ro_root_equal_to_a_listed_ro_path_is_not_duplicated(&[("sub", RootMode::Ro)], &["sub"], &[], &[], &[])]
#[case::rw_root_holding_listed_paths_is_read_only(&[("", RootMode::Rw)], &[".git"], &["target"], &[""], &[])]
#[case::rw_root_inside_a_listed_ro_path_gets_no_bind(&[("sub", RootMode::Rw)], &[""], &[], &[], &[])]
#[case::rw_root_inside_a_listed_rw_path_gets_no_bind(&[("target", RootMode::Rw)], &[], &[""], &[], &[])]
#[case::ro_root_inside_a_listed_rw_path_is_still_bound(&[("sub", RootMode::Ro)], &[], &[""], &["sub"], &[])]
#[case::ro_root_equal_to_a_listed_rw_path_is_still_bound_read_only(&[("", RootMode::Rw), ("sub", RootMode::Ro)], &[], &["sub"], &["", "sub"], &[])]
#[case::rw_root_inside_a_listed_rw_path_holding_a_listed_ro_path_gets_no_bind(&[("", RootMode::Rw), ("sub", RootMode::Rw)], &["sub/.git"], &[""], &[], &[])]
fn with_root_binds_never_widens_the_listed_sandbox(
    #[case] roots: &[(&str, RootMode)],
    #[case] listed_ro: &[&str],
    #[case] listed_rw: &[&str],
    #[case] added_ro: &[&str],
    #[case] added_rw: &[&str],
) {
    let dir = tmp();
    let w = dir.path().canonicalize().expect("canonical");
    for sub in ["sub", "sub/.git", ".git", "target"] {
        std::fs::create_dir(w.join(sub)).expect("mkdir");
    }
    let roots: Vec<Root> = roots
        .iter()
        .map(|&(rel, mode)| match mode {
            RootMode::Rw => Root::rw(at(&w, rel)),
            RootMode::Ro => Root::ro(at(&w, rel)),
        })
        .collect();
    let listed = SandboxSpec {
        ro: all_at(&w, listed_ro),
        rw: all_at(&w, listed_rw),
        network: false,
    };

    let got = listed.with_root_binds(&roots, None).expect("roots resolve");

    assert_eq!(got.ro, all_at(&w, &[listed_ro, added_ro].concat()), "ro");
    assert_eq!(got.rw, all_at(&w, &[listed_rw, added_rw].concat()), "rw");
}

/// A canonical temp dir holding the `dirs` and the `(link, target)` symlinks, relative to it.
#[cfg(unix)]
fn linked_tree(dirs: &[&str], links: &[(&str, &str)]) -> (TempDir, PathBuf) {
    let dir = tmp();
    let w = dir.path().canonicalize().expect("canonical");
    for sub in dirs {
        std::fs::create_dir_all(w.join(sub)).expect("mkdir");
    }
    for (link, target) in links {
        std::os::unix::fs::symlink(target, w.join(link)).expect("symlink");
    }
    (dir, w)
}

#[cfg(unix)]
#[rstest]
#[case::root_is_the_link("real_vendor", ("vendor", "real_vendor"), "vendor", "vendor")]
#[case::ancestor_is_the_link("real/vendor", ("lnk", "real"), "lnk/vendor", "lnk")]
fn with_root_binds_refuses_an_ro_root_behind_a_link_in_a_writable_mount(
    #[case] dir: &str,
    #[case] link: (&str, &str),
    #[case] ro_root: &str,
    #[case] named_link: &str,
) {
    let (_dir, w) = linked_tree(&[dir], &[link]);
    let roots = vec![Root::rw(&w), Root::ro(w.join(ro_root))];

    let err = spec(&[], &[], false)
        .with_root_binds(&roots, None)
        .expect_err("Bash could replace the link");

    let SandboxError::InvalidPath { field, reason, .. } = err else {
        panic!("expected InvalidPath, got {err:?}");
    };
    assert_eq!(field, "roots");
    let link = w.join(named_link).display().to_string();
    assert!(reason.contains(&link), "{reason}");
}

#[cfg(unix)]
#[test]
fn with_root_binds_keeps_an_ro_root_behind_a_link_outside_every_writable_mount() {
    let (_dir, w) = linked_tree(&["work", "ro_dir"], &[("link_to_ro", "ro_dir")]);
    let roots = vec![Root::rw(w.join("work")), Root::ro(w.join("link_to_ro"))];

    let got = spec(&[], &[], false)
        .with_root_binds(&roots, None)
        .expect("the link is not mounted writable");

    assert_eq!(got.ro, vec![w.join("ro_dir")]);
    assert_eq!(got.rw, vec![w.join("work")]);
}

#[cfg(unix)]
#[test]
fn with_root_binds_keeps_an_ro_root_behind_a_link_under_a_read_only_mount() {
    let (_dir, w) = linked_tree(&["sealed/real", "target"], &[("sealed/lnk", "real")]);
    let roots = vec![Root::rw(&w), Root::ro(w.join("sealed/lnk"))];
    let listed = spec(&[&w.join("sealed")], &[&w.join("target")], false);

    let got = listed
        .with_root_binds(&roots, None)
        .expect("a read-only mount sits over the link");

    assert!(got.ro.contains(&w.join("sealed/real")), "{got:?}");
}

/// A handle that is never executed; a test that runs it would fail loudly.
#[cfg(all(feature = "sandbox", target_os = "linux"))]
fn fake_bwrap() -> Bwrap {
    Bwrap::at(Path::new("/bin/sh")).expect("a file on every Unix host")
}

#[cfg(all(feature = "sandbox", not(target_os = "linux")))]
#[test]
fn off_linux_a_sandbox_is_refused() {
    let err = Bwrap::locate().expect_err("bubblewrap is Linux only");
    assert!(
        matches!(err, SandboxError::UnsupportedPlatform { .. }),
        "{err:?}"
    );
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
mod linux {
    use std::collections::BTreeMap;
    use std::ffi::OsStr;
    use std::net::TcpListener;
    use std::os::unix::fs::PermissionsExt as _;
    use std::sync::Arc;
    use std::time::Duration;

    use serde_json::{Value, json};

    use super::*;
    use crate::error::{NodeError, ToolError};
    use crate::events::{Redactor, ToolDenialCode};
    use crate::node::shell::ShellExecutor;
    use crate::node::{NodeExecutor, NodeRequest, ShellNodeRequest};
    use crate::sandbox::probe_test::{Probe, with_heartbeat};
    use crate::tool::{BashHandler, ToolHandler, ToolInvocation, WriteHandler};

    fn bwrap() -> Arc<dyn SandboxBackend> {
        Arc::new(Bwrap::locate().expect("bubblewrap is required to run the sandbox tests"))
    }

    /// The directory tests run in, which a sandboxed command starts in.
    fn here() -> PathBuf {
        std::env::current_dir()
            .and_then(|dir| dir.canonicalize())
            .expect("current dir")
    }

    async fn run(
        sandbox: Option<SandboxSpec>,
        bwrap: Option<Arc<dyn SandboxBackend>>,
        argv: &[&str],
        env: BTreeMap<String, String>,
        timeout: Option<Duration>,
    ) -> Result<Value, NodeError> {
        let secrets = BTreeMap::from([("T".to_string(), "s3cret-value".to_string())]);
        let exec = ShellExecutor::with_config(
            Arc::new(crate::events::InMemorySink::new()),
            1 << 20,
            Arc::new(Redactor::new(&secrets)),
        )
        .with_sandbox(bwrap);
        let request = NodeRequest::Shell(ShellNodeRequest {
            command: argv[0].to_string(),
            args: argv[1..].iter().map(ToString::to_string).collect(),
            stdin: None,
            env,
            timeout,
            sandbox,
            cwd: None,
        });
        exec.execute("run_test", "n", request)
            .await
            .map(|r| r.output)
    }

    async fn sh(sandbox: &SandboxSpec, script: &str, args: &[&Path]) -> Value {
        let mut cmdline = vec!["sh", "-c", script, "sh"];
        let paths: Vec<String> = args.iter().map(|p| p.display().to_string()).collect();
        cmdline.extend(paths.iter().map(String::as_str));
        run(
            Some(sandbox.clone()),
            Some(bwrap()),
            &cmdline,
            BTreeMap::new(),
            None,
        )
        .await
        .expect("the command runs")
    }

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
    fn argv_pins_parents_across_nested_writable_mounts(
        #[case] vendor: &str,
        #[case] pinned: &[&str],
    ) {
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

        let err = sandbox_args(&spec(&[], &[mounted.path()], false), other.path())
            .expect_err("must fail");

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
    fn locate_in_finds_bwrap_only_on_the_given_path() {
        let empty = tmp();
        let err = Bwrap::locate_in(Some(empty.path().as_os_str())).expect_err("absent");
        assert!(matches!(err, SandboxError::BwrapNotFound { .. }), "{err:?}");
        assert!(matches!(
            Bwrap::locate_in(None),
            Err(SandboxError::BwrapNotFound { .. })
        ));

        let dir = tmp();
        std::fs::write(dir.path().join("bwrap"), b"").expect("write");
        std::fs::set_permissions(
            dir.path().join("bwrap"),
            std::fs::Permissions::from_mode(0o755),
        )
        .expect("make executable");
        let found = Bwrap::locate_in(Some(dir.path().as_os_str())).expect("present");
        assert_eq!(found.program(), dir.path().join("bwrap"));
    }

    #[test]
    fn bwrap_lookup_skips_directories_and_non_executable_files() {
        let directory = tmp();
        std::fs::create_dir(directory.path().join("bwrap")).expect("not a file");
        let data = tmp();
        let non_executable = data.path().join("bwrap");
        std::fs::write(&non_executable, b"fixture").expect("write data file");
        std::fs::set_permissions(&non_executable, std::fs::Permissions::from_mode(0o644))
            .expect("make non-executable");
        let bin = tmp();
        let executable = bin.path().join("bwrap");
        std::fs::write(&executable, b"#!/bin/sh\n").expect("write executable");
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o755))
            .expect("make executable");
        let path = std::env::join_paths([directory.path(), data.path(), bin.path()]).expect("PATH");

        let found = Bwrap::locate_in(Some(&path)).expect("the executable is on PATH");

        assert_eq!(found.program(), executable);
        assert!(matches!(
            Bwrap::at(&non_executable),
            Err(SandboxError::BwrapNotFound { .. })
        ));
        assert!(matches!(
            Bwrap::at(&directory.path().join("bwrap")),
            Err(SandboxError::BwrapNotFound { .. })
        ));
    }

    #[test]
    fn bwrap_lookup_skips_a_file_its_owner_cannot_execute() {
        if rustix::process::geteuid().is_root() {
            return;
        }
        let first = tmp();
        let second = tmp();
        let denied = first.path().join("bwrap");
        let executable = second.path().join("bwrap");
        for (path, mode) in [(&denied, 0o655), (&executable, 0o755)] {
            std::fs::write(path, b"#!/bin/sh\nexit 0\n").expect("write fixture");
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
                .expect("set fixture mode");
        }
        let path = std::env::join_paths([first.path(), second.path()]).expect("PATH");

        let found = Bwrap::locate_in(Some(&path)).expect("the second candidate is executable");

        assert_eq!(found.program(), executable);
        assert!(matches!(
            Bwrap::at(&denied),
            Err(SandboxError::BwrapNotFound { .. })
        ));
    }

    #[test]
    fn a_missing_bwrap_stops_the_run_with_a_typed_error() {
        let dir = tmp();
        let mut sandbox = spec(&[], &[dir.path()], false);
        let sites = [SandboxSite {
            spec: &mut sandbox,
            roots: None,
        }];

        let err = prepare(sites, dir.path(), || {
            Bwrap::at(Path::new("/nonexistent/bwrap"))
        })
        .expect_err("run must refuse to start");

        let SandboxError::BwrapNotFound { searched } = err else {
            panic!("expected BwrapNotFound, got {err:?}");
        };
        assert!(searched.contains("/nonexistent/bwrap"), "{searched}");
    }

    #[tokio::test]
    async fn a_sandboxed_request_without_bwrap_fails_instead_of_running_open() {
        let dir = tmp();
        let sandbox = spec(&[&here()], &[dir.path()], false);

        let err = run(Some(sandbox), None, &["true"], BTreeMap::new(), None)
            .await
            .expect_err("must not run unconfined");

        let NodeError::Execution { source, .. } = err else {
            panic!("expected Execution, got {err:?}");
        };
        assert!(
            matches!(
                source.downcast_ref::<SandboxError>(),
                Some(SandboxError::NotPrepared)
            ),
            "{source:?}",
        );
    }

    #[tokio::test]
    async fn write_inside_rw_succeeds_and_lands_on_the_host() {
        let rw = tmp();
        let sandbox = spec(&[&here()], &[rw.path()], false);
        let target = rw.path().join("out.txt");

        let out = sh(&sandbox, "echo kept > \"$1\"", &[&target]).await;

        assert_eq!(out["exit_code"], json!(0), "{out}");
        assert_eq!(std::fs::read_to_string(&target).expect("written"), "kept\n");
    }

    #[tokio::test]
    async fn write_outside_rw_fails() {
        let rw = tmp();
        let unmounted = tmp();
        let sandbox = spec(&[&here()], &[rw.path()], false);

        // One path is not mounted at all; the other sits on a read-only mount.
        let hidden = unmounted.path().join("hidden.txt");
        let read_only = here().join("written-by-sandbox-test.txt");
        let out = sh(&sandbox, "echo x > \"$1\"", &[&hidden]).await;
        let out_ro = sh(&sandbox, "echo x > \"$1\"", &[&read_only]).await;

        assert_ne!(out["exit_code"], json!(0), "{out}");
        assert_ne!(out_ro["exit_code"], json!(0), "{out_ro}");
        assert!(!hidden.exists() && !read_only.exists());
    }

    #[tokio::test]
    async fn host_files_outside_the_mounts_are_invisible() {
        let rw = tmp();
        let secret = tmp();
        std::fs::write(secret.path().join("token"), "hunter2").expect("write");
        let sandbox = spec(&[&here()], &[rw.path()], false);

        let out = sh(&sandbox, "cat \"$1\"", &[&secret.path().join("token")]).await;

        assert_ne!(out["exit_code"], json!(0), "{out}");
        assert!(
            !out["stdout"]
                .as_str()
                .unwrap_or_default()
                .contains("hunter2")
        );
    }

    /// `bash` opens the connection itself, so no client tool is needed.
    const CONNECT: &str = "exec 3<>/dev/tcp/127.0.0.1/$1";

    #[tokio::test]
    async fn network_is_unreachable_unless_enabled() {
        let rw = tmp();
        let listener = TcpListener::bind("127.0.0.1:0").expect("listener");
        let port = listener.local_addr().expect("addr").port().to_string();
        let connect = |network: bool| {
            let sandbox = spec(&[&here()], &[rw.path()], network);
            let port = port.clone();
            async move {
                run(
                    Some(sandbox),
                    Some(bwrap()),
                    &["bash", "-c", CONNECT, "bash", &port],
                    BTreeMap::new(),
                    None,
                )
                .await
                .expect("the command runs")
            }
        };

        let reachable = connect(true).await;
        let isolated = connect(false).await;

        assert_eq!(reachable["exit_code"], json!(0), "control: {reachable}");
        assert_ne!(isolated["exit_code"], json!(0), "{isolated}");
    }

    #[tokio::test]
    async fn env_reaches_the_child_and_stays_redacted_in_output() {
        let rw = tmp();
        let sandbox = spec(&[&here()], &[rw.path()], false);
        let env = BTreeMap::from([("T".to_string(), "s3cret-value".to_string())]);

        let seen = run(
            Some(sandbox.clone()),
            Some(bwrap()),
            &["sh", "-c", "test \"$T\" = s3cret-value && echo present"],
            env.clone(),
            None,
        )
        .await
        .expect("runs");
        let echoed = run(
            Some(sandbox),
            Some(bwrap()),
            &["sh", "-c", "echo \"$T\""],
            env,
            None,
        )
        .await
        .expect("runs");

        assert_eq!(seen["stdout"].as_str().map(str::trim), Some("present"));
        let stdout = echoed["stdout"].as_str().expect("stdout");
        assert!(!stdout.contains("s3cret-value"), "secret leaked: {stdout}");
    }

    #[tokio::test]
    async fn timeout_kills_what_the_command_left_running() {
        let rw = tmp();
        let sandbox = spec(&[&here()], &[rw.path()], false);
        let late = rw.path().join("late");

        let out = run(
            Some(sandbox),
            Some(bwrap()),
            &[
                "sh",
                "-c",
                "(sleep 2; touch \"$1\") & sleep 30",
                "sh",
                &late.display().to_string(),
            ],
            BTreeMap::new(),
            Some(Duration::from_secs(1)),
        )
        .await
        .expect("runs");
        tokio::time::sleep(Duration::from_millis(2500)).await;

        assert_eq!(out["timed_out"], json!(true), "{out}");
        assert!(!late.exists(), "a background process outlived the timeout");
    }

    fn bash_in(rw: &Path) -> (BashHandler, SandboxSpec, Vec<Root>) {
        let sandbox = spec(&[], &[rw], false);
        (
            BashHandler::with_sandbox(Some(bwrap())),
            sandbox,
            vec![Root::rw(rw)],
        )
    }

    async fn bash(
        handler: &BashHandler,
        sandbox: &SandboxSpec,
        roots: &[Root],
        args: Value,
    ) -> Result<String, ToolError> {
        let inv = ToolInvocation {
            sandbox: Some(sandbox),
            ..ToolInvocation::for_test_with_roots("c1", roots)
        };
        handler.invoke(inv, args).await
    }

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
            handler.invoke(inv, json!({ "command": "printf confined" })),
        )
        .await
        .expect("Bash ran in bubblewrap");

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
            let request = NodeRequest::Shell(ShellNodeRequest {
                command: "sh".into(),
                args: vec!["-c".into(), "printf confined".into()],
                stdin: None,
                env: BTreeMap::new(),
                timeout: None,
                sandbox: Some(sandbox),
                cwd: workspace.map(Path::to_path_buf),
            });
            let result = with_heartbeat(
                probe,
                &fixture,
                shell.execute("run_test", "shell#1", request),
            )
            .await
            .expect("shell ran in bubblewrap");
            assert_eq!(result.output["exit_code"], 0);
            assert_eq!(result.output["stdout"], "confined");
        }
    }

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

    fn canonical_tmp() -> (TempDir, PathBuf) {
        let dir = tmp();
        let path = dir.path().canonicalize().expect("canonical");
        (dir, path)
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
}
