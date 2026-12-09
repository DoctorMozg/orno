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
    let located = prepare(Vec::new(), Path::new("."), || {
        panic!("bwrap must not be looked up when no sandbox is configured")
    })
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

    let err = prepare(sites, Path::new("."), || {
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
    use std::sync::Arc;
    use std::time::Duration;

    use serde_json::{Value, json};

    use super::*;
    use crate::error::{NodeError, ToolError};
    use crate::events::Redactor;
    use crate::node::shell::ShellExecutor;
    use crate::node::{NodeExecutor, NodeRequest, ShellNodeRequest};
    use crate::tool::{BashHandler, ToolHandler, ToolInvocation};

    fn bwrap() -> Arc<Bwrap> {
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
        bwrap: Option<Arc<Bwrap>>,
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
        let found = Bwrap::locate_in(Some(dir.path().as_os_str())).expect("present");
        assert_eq!(found.program(), dir.path().join("bwrap"));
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

    #[tokio::test]
    async fn bash_tool_ro_root_nested_in_an_rw_root_stays_writable() {
        let (_a, rw) = canonical_tmp();
        let nested = rw.join("vendor");
        std::fs::create_dir(&nested).expect("mkdir");
        let roots = vec![Root::rw(&rw), Root::ro(&nested)];
        let target = nested.join("x");

        let out = bash(
            &BashHandler::with_sandbox(Some(bwrap())),
            &spec(&[], &[], false),
            &roots,
            json!({ "command": format!("touch {}", target.display()) }),
        )
        .await
        .expect("runs");

        assert!(out.contains("exit_code: 0"), "{out}");
        assert!(
            target.exists(),
            "the enclosing rw root wins, as in the path jail"
        );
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
}
