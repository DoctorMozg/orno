use std::fs;
use std::os::unix::fs::PermissionsExt as _;

use super::{hook_stops_updates, install_hook};

/// A process forked by another call holds a copy of the hook's write handle until it execs,
/// and Linux refuses to run a file that is open for writing.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_hook_still_open_for_writing_elsewhere_is_tried_again() {
    use std::cell::Cell;

    use super::{HookTrial, retry_until_started, try_hook};

    let dir = tempfile::tempdir().expect("tempdir");
    install_hook(dir.path()).await.expect("install the hook");
    let writer = fs::OpenOptions::new()
        .append(true)
        .open(dir.path().join("reference-transaction"))
        .expect("hold the hook open");
    let writer = Cell::new(Some(writer));

    let outcome = retry_until_started(async || {
        let trial = try_hook(dir.path()).await;
        if matches!(trial, Ok(HookTrial::NotStarted)) {
            drop(writer.take());
        }
        trial
    })
    .await
    .expect("try the hook until it starts");

    assert_eq!(outcome, HookTrial::Refused);
    assert!(writer.take().is_none(), "the hook was never busy");
}

/// A hook that never starts must not hold up the merge for long.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_hook_that_stays_busy_is_given_up() {
    let dir = tempfile::tempdir().expect("tempdir");
    install_hook(dir.path()).await.expect("install the hook");
    let _writer = fs::OpenOptions::new()
        .append(true)
        .open(dir.path().join("reference-transaction"))
        .expect("hold the hook open");

    assert!(!hook_stops_updates(dir.path()).await.expect("probe"));
}

#[tokio::test]
async fn a_hook_git_does_not_run_guards_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    install_hook(dir.path()).await.expect("install the hook");
    let hook = dir.path().join("reference-transaction");
    fs::set_permissions(&hook, fs::Permissions::from_mode(0o600)).expect("chmod");

    assert!(!hook_stops_updates(dir.path()).await.expect("probe"));
}
