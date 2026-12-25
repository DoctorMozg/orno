//! Preparing sandboxes before a run.

use super::*;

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
