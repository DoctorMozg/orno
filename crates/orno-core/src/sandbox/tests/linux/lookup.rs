//! Finding `bwrap`, and runs that cannot find it.

use super::*;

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
