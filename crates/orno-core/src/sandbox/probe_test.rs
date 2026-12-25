use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, mpsc};
use std::thread;
use std::time::Duration;

/// Distinguishes probes when several filesystem operations visit one path.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum Probe {
    RebaseCurrentDir,
    RebaseOldRoot,
    RebaseWorkspace,
    RebaseMount,
    BashRoot,
    BashRwMount,
    BashRootMetadata,
    BashLinkParent,
    BashCwdFallback,
    BashPrivateCwdFallback,
    ShellCwdFallback,
    BwrapCwd,
    #[cfg(feature = "sandbox")]
    BwrapSystemMetadata,
    #[cfg(feature = "sandbox")]
    BwrapSystemReadLink,
    #[cfg(feature = "sandbox")]
    BwrapNetworkDir,
    CommandOverlapMount,
    CommandOverlapRoot,
}

type Callback = Box<dyn FnOnce() + Send>;
static OBSERVERS: Mutex<BTreeMap<(Probe, PathBuf), Callback>> = Mutex::new(BTreeMap::new());

fn wait_for_heartbeat(probe: Probe, path: &Path) {
    let observer = {
        let mut observers = OBSERVERS.lock().expect("probe registry");
        match probe {
            // A rebase observer can register the unique fixture containing its destination.
            Probe::RebaseCurrentDir
            | Probe::RebaseOldRoot
            | Probe::RebaseWorkspace
            | Probe::RebaseMount => path
                .ancestors()
                .find_map(|dir| observers.remove(&(probe, dir.to_path_buf()))),
            _ => observers.remove(&(probe, path.to_path_buf())),
        }
    };
    if let Some(observer) = observer {
        observer();
    }
}

/// Waits outside the registry lock before the filesystem operation runs on this thread.
pub(crate) fn observe<T>(probe: Probe, path: &Path, operation: impl FnOnce() -> T) -> T {
    wait_for_heartbeat(probe, path);
    operation()
}

/// Uses the invocation's private mount to identify a lookup of a shared host path.
pub(crate) fn observe_for_sandbox<T>(
    probe: Probe,
    spec: Option<&super::SandboxSpec>,
    operation: impl FnOnce() -> T,
) -> T {
    if let Some(spec) = spec {
        for mount in spec.ro.iter().chain(&spec.rw) {
            wait_for_heartbeat(probe, mount);
        }
    }
    operation()
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
/// Runs `action` just before the probed operation reaches `path`, so a test can
/// change the filesystem at one exact point of a synchronous call.
pub(crate) fn with_action<T>(
    probe: Probe,
    path: &Path,
    action: impl FnOnce() + Send + 'static,
    run: impl FnOnce() -> T,
) -> T {
    let key = (probe, path.to_path_buf());
    let previous = OBSERVERS
        .lock()
        .expect("probe registry")
        .insert(key.clone(), Box::new(action));
    assert!(
        previous.is_none(),
        "duplicate {probe:?} observer at {path:?}"
    );
    let result = run();
    OBSERVERS.lock().expect("probe registry").remove(&key);
    result
}

/// Holds a worker probe until a sibling on the current-thread runtime advances.
pub(crate) fn with_heartbeat<T>(
    probe: Probe,
    path: &Path,
    run: impl Future<Output = T>,
) -> impl Future<Output = T> {
    let run = Box::pin(run);
    async move {
        let runtime = thread::current().id();
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let (beat, acknowledge) = mpsc::channel();
        let observer = Box::new(move || {
            let on_worker = thread::current().id() != runtime;
            entered.send(on_worker).expect("heartbeat receiver");
            if on_worker {
                acknowledge
                    .recv_timeout(Duration::from_secs(5))
                    .expect("runtime heartbeat while the probe is pending");
            }
        });
        let key = (probe, path.to_path_buf());
        let previous = OBSERVERS
            .lock()
            .expect("probe registry")
            .insert(key.clone(), observer);
        assert!(
            previous.is_none(),
            "duplicate {probe:?} observer at {path:?}"
        );

        let joined = tokio::time::timeout(Duration::from_secs(8), async {
            tokio::join!(run, async {
                let on_worker = waiting.await.expect("probe observer");
                if on_worker {
                    beat.send(()).expect("probe still waiting");
                }
                on_worker
            })
        })
        .await;
        OBSERVERS.lock().expect("probe registry").remove(&key);
        let (result, on_worker) =
            joined.unwrap_or_else(|_| panic!("{probe:?} at {path:?} or its operation timed out"));
        assert!(on_worker, "{probe:?} ran on the async runtime thread");
        result
    }
}
