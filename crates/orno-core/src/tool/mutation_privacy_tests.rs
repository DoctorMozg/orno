use crate::test_support::scoped_dispatch::scoped_dispatch;
use std::fs;
use std::io::{Read as _, Seek as _};
#[cfg(target_os = "linux")]
use std::mem::MaybeUninit;
use std::os::unix::fs::symlink;

use rstest::rstest;
#[cfg(target_os = "linux")]
use rustix::{fd::OwnedFd, fs::inotify, io::Errno};
use serde_json::json;
use tempfile::TempDir;
use tracing::instrument::WithSubscriber as _;

use super::*;
use crate::error::ToolError;
use crate::middleware::{MiddlewareConfig, ResolvedMiddleware};
use crate::pipeline::Root;

const PRIVATE_NAME: &str = "synthetic-private-filename";

#[cfg(target_os = "linux")]
fn watch_file_io<'a>(
    target: &std::path::Path,
    buffer: &'a mut [MaybeUninit<u8>],
) -> inotify::Reader<'a, OwnedFd> {
    let watch =
        inotify::init(inotify::CreateFlags::NONBLOCK | inotify::CreateFlags::CLOEXEC).unwrap();
    inotify::add_watch(
        &watch,
        target,
        inotify::WatchFlags::OPEN | inotify::WatchFlags::ACCESS,
    )
    .unwrap();
    inotify::Reader::new(watch, buffer)
}

#[cfg(target_os = "linux")]
fn assert_file_read(activity: &mut inotify::Reader<'_, OwnedFd>) {
    assert!(
        activity
            .next()
            .unwrap()
            .events()
            .contains(inotify::ReadFlags::OPEN)
    );
    assert!(
        activity
            .next()
            .unwrap()
            .events()
            .contains(inotify::ReadFlags::ACCESS)
    );
}

fn privacy_for_path(pattern: &str) -> ResolvedMiddleware {
    let config: MiddlewareConfig = serde_json::from_value(json!({
        "pii": {"recognizers": [{
            "id": "mutation_path",
            "kind": "regex",
            "pattern": pattern,
            "action": "redact"
        }]}
    }))
    .unwrap();
    config.resolve(None)
}

async fn invoke_with_trace(
    handler: &dyn ToolHandler,
    inv: ToolInvocation<'_>,
    path: &str,
) -> (Result<String, ToolError>, String) {
    let args = if handler.name() == "Write" {
        json!({"path": path, "content": "updated"})
    } else {
        json!({"path": path, "old_string": "original", "new_string": "updated"})
    };
    let mut trace = tempfile::tempfile().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_span_events(tracing_subscriber::fmt::format::FmtSpan::NEW)
        .with_writer(trace.try_clone().unwrap())
        .finish();
    let result = async {
        tracing::trace!("mutation fixture active");
        handler.invoke(inv, args).await
    }
    .with_subscriber(scoped_dispatch(subscriber))
    .await;
    trace.rewind().unwrap();
    let mut logs = String::new();
    trace.read_to_string(&mut logs).unwrap();
    assert!(logs.contains("mutation fixture active"));
    (result, logs)
}

#[rstest]
#[case::write(&WriteHandler)]
#[case::edit(&EditHandler)]
#[tokio::test]
async fn checks_jailed_symlink_target_before_mutation(#[case] handler: &dyn ToolHandler) {
    let root = TempDir::new().unwrap();
    let target = root.path().join(PRIVATE_NAME);
    fs::write(&target, "original").unwrap();
    symlink(&target, root.path().join("ordinary.txt")).unwrap();
    #[cfg(target_os = "linux")]
    let mut buffer = [MaybeUninit::uninit(); 64];
    #[cfg(target_os = "linux")]
    let mut activity = watch_file_io(&target, &mut buffer);
    let roots = [Root::rw(root.path())];
    let middleware = privacy_for_path(&format!("{PRIVATE_NAME}$"));
    let mut inv = ToolInvocation::for_test_with_roots("mutation-on", &roots);
    inv.middleware = Some(&middleware);

    let (result, logs) = invoke_with_trace(handler, inv, "ordinary.txt").await;
    #[cfg(target_os = "linux")]
    assert!(matches!(activity.next(), Err(Errno::AGAIN)));
    assert_eq!(fs::read_to_string(&target).unwrap(), "original");
    // The verification read is also a positive control for the inode watch.
    #[cfg(target_os = "linux")]
    assert_file_read(&mut activity);
    let error = result.expect_err("the resolved target must be refused");
    assert!(matches!(error, ToolError::PrivacyBlocked { .. }));
    assert!(!error.to_string().contains(PRIVATE_NAME));
    assert!(!logs.contains(PRIVATE_NAME));

    let redactor = Redactor::new(&std::collections::BTreeMap::from([(
        "SYNTHETIC_PATH".to_owned(),
        PRIVATE_NAME.to_owned(),
    )]));
    let mut inv = ToolInvocation::for_test_with_roots("secret-only", &roots);
    inv.redactor = Some(&redactor);
    let (result, logs) = invoke_with_trace(handler, inv, "ordinary.txt").await;
    assert!(matches!(result, Err(ToolError::PrivacyBlocked { .. })));
    assert!(!logs.contains(PRIVATE_NAME));
    assert_eq!(fs::read_to_string(&target).unwrap(), "original");

    let inv = ToolInvocation::for_test_with_roots("mutation-off", &roots);
    let (result, logs) = invoke_with_trace(handler, inv, "ordinary.txt").await;
    assert!(result.unwrap().contains(PRIVATE_NAME));
    assert!(logs.contains(PRIVATE_NAME));
    assert_eq!(fs::read_to_string(&target).unwrap(), "updated");
}

#[tokio::test]
async fn write_checks_canonical_root_before_creating_parents() {
    let fixture = TempDir::new().unwrap();
    let target_root = fixture.path().join(PRIVATE_NAME);
    fs::create_dir(&target_root).unwrap();
    let root_alias = fixture.path().join("root-alias");
    symlink(&target_root, &root_alias).unwrap();
    let roots = [Root::rw(root_alias)];
    let middleware = privacy_for_path(&format!("{PRIVATE_NAME}/"));
    let mut inv = ToolInvocation::for_test_with_roots("mutation-on", &roots);
    inv.middleware = Some(&middleware);

    let (result, logs) = invoke_with_trace(&WriteHandler, inv, "new-parent/ordinary.txt").await;
    assert!(!target_root.join("new-parent").exists());
    assert!(matches!(result, Err(ToolError::PrivacyBlocked { .. })));
    assert!(!logs.contains(PRIVATE_NAME));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn edit_checks_canonical_root_before_reading_original() {
    let fixture = TempDir::new().unwrap();
    let target_root = fixture.path().join(PRIVATE_NAME);
    fs::create_dir(&target_root).unwrap();
    let root_alias = fixture.path().join("root-alias");
    symlink(&target_root, &root_alias).unwrap();
    let target = target_root.join("ordinary.txt");
    fs::write(&target, [0xff]).unwrap();
    let mut buffer = [MaybeUninit::uninit(); 64];
    let mut activity = watch_file_io(&target, &mut buffer);
    let roots = [Root::rw(root_alias)];
    let middleware = privacy_for_path(&format!("{PRIVATE_NAME}/"));
    let mut inv = ToolInvocation::for_test_with_roots("mutation-on", &roots);
    inv.middleware = Some(&middleware);

    let (result, logs) = invoke_with_trace(&EditHandler, inv, "ordinary.txt").await;
    assert!(matches!(activity.next(), Err(Errno::AGAIN)));
    assert!(matches!(result, Err(ToolError::PrivacyBlocked { .. })));
    assert!(!logs.contains(PRIVATE_NAME));

    let inv = ToolInvocation::for_test_with_roots("mutation-off", &roots);
    let (result, _) = invoke_with_trace(&EditHandler, inv, "ordinary.txt").await;
    assert_file_read(&mut activity);
    assert!(matches!(
        result,
        Err(ToolError::Recoverable {
            kind: crate::error::RecoverableKind::InvalidData,
            ..
        })
    ));
    assert_eq!(fs::read(&target).unwrap(), [0xff]);
}

#[rstest]
#[case::write(&WriteHandler)]
#[case::edit(&EditHandler)]
#[tokio::test]
async fn protects_jail_failure_diagnostics(#[case] handler: &dyn ToolHandler) {
    let root = TempDir::new().unwrap();
    let directory = root.path().join(PRIVATE_NAME);
    fs::create_dir(&directory).unwrap();
    symlink(&directory, root.path().join("ordinary.txt")).unwrap();
    let roots = [Root::rw(root.path())];
    let middleware = privacy_for_path(&format!("{PRIVATE_NAME}$"));
    let mut inv = ToolInvocation::for_test_with_roots("mutation-on", &roots);
    inv.middleware = Some(&middleware);

    let (result, logs) = invoke_with_trace(handler, inv, "ordinary.txt").await;
    let error = result.expect_err("the jail must reject a directory");
    assert!(matches!(error, ToolError::Denied { .. }));
    assert!(!error.to_string().contains(PRIVATE_NAME));
    assert!(!logs.contains(PRIVATE_NAME));
    assert_eq!(fs::read_dir(&directory).unwrap().count(), 0);

    let redactor = Redactor::new(&std::collections::BTreeMap::from([(
        "SYNTHETIC_PATH".to_owned(),
        PRIVATE_NAME.to_owned(),
    )]));
    let mut inv = ToolInvocation::for_test_with_roots("secret-only", &roots);
    inv.redactor = Some(&redactor);
    let (result, logs) = invoke_with_trace(handler, inv, "ordinary.txt").await;
    let error = result.expect_err("the jail must reject a directory");
    assert!(matches!(error, ToolError::Denied { .. }));
    assert!(!error.to_string().contains(PRIVATE_NAME));
    assert!(!logs.contains(PRIVATE_NAME));

    let inv = ToolInvocation::for_test_with_roots("mutation-off", &roots);
    let (result, _) = invoke_with_trace(handler, inv, "ordinary.txt").await;
    let error = result.expect_err("the jail must reject a directory");
    assert!(matches!(error, ToolError::Denied { .. }));
    assert!(error.to_string().contains(PRIVATE_NAME));
    assert!(error.to_string().contains("not a regular file"));
}

#[rstest]
#[case::write(&WriteHandler)]
#[case::edit(&EditHandler)]
#[tokio::test]
async fn allows_unmatched_canonical_path(#[case] handler: &dyn ToolHandler) {
    let root = TempDir::new().unwrap();
    let target = root.path().join("ordinary.txt");
    fs::write(&target, "original").unwrap();
    let roots = [Root::rw(root.path())];
    let middleware = privacy_for_path(&format!("{PRIVATE_NAME}$"));
    let mut inv = ToolInvocation::for_test_with_roots("mutation-on", &roots);
    inv.middleware = Some(&middleware);

    let (result, logs) = invoke_with_trace(handler, inv, "ordinary.txt").await;
    assert!(result.unwrap().contains("ordinary.txt"));
    assert!(logs.contains("ordinary.txt"));
    assert_eq!(fs::read_to_string(target).unwrap(), "updated");
}
