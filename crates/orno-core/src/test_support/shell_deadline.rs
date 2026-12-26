//! A real shell that outlives a deadline measured in paused time.

use std::path::Path;

pub(crate) const SHELL_DEADLINE_FIXTURE: &str = r#"
echo partial-out
echo partial-err >&2
: > "$1/ready" || exit 1
remaining=1000
while [ ! -f "$1/probe" ] && [ "$remaining" -gt 0 ]; do
    sleep 0.1 || exit 1
    remaining=$((remaining - 1))
done
[ -f "$1/probe" ] && : > "$1/alive" && exec sleep 100
"#;

fn watch_shell_deadline_markers(
    markers: [(std::path::PathBuf, tokio::sync::oneshot::Sender<()>); 2],
    wait_for_finish: &std::sync::mpsc::Receiver<()>,
) {
    use std::sync::mpsc::RecvTimeoutError;
    use std::time::{Duration, Instant};

    let deadline = Instant::now() + Duration::from_secs(10);
    for (marker, notify) in markers {
        while !marker.is_file() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "shell never wrote {marker:?}");
            if wait_for_finish.recv_timeout(remaining.min(Duration::from_millis(10)))
                != Err(RecvTimeoutError::Timeout)
            {
                return;
            }
        }
        if notify.send(()).is_err() {
            return;
        }
    }
    assert_ne!(
        wait_for_finish.recv_timeout(deadline.saturating_duration_since(Instant::now())),
        Err(RecvTimeoutError::Timeout),
        "shell timeout did not settle"
    );
}

pub(crate) async fn run_past_shell_deadline<T>(
    fixture: &Path,
    limit: std::time::Duration,
    run: impl Future<Output = T>,
) -> T {
    use std::sync::mpsc;
    use std::time::Duration;

    const TICK: Duration = Duration::from_millis(1);

    let (ready, wait_for_ready) = tokio::sync::oneshot::channel();
    let (alive, wait_for_alive) = tokio::sync::oneshot::channel();
    let (finished, wait_for_finish) = mpsc::channel::<()>();
    let markers = [
        (fixture.join("ready"), ready),
        (fixture.join("alive"), alive),
    ];
    // Keep automatic advances disabled until the real shell and VM have settled.
    let mut watchdog = tokio::task::spawn_blocking(move || {
        watch_shell_deadline_markers(markers, &wait_for_finish);
    });

    let cutoff = tokio::time::Instant::now() + limit;
    let run_at_cutoff = async {
        tokio::pin!(run);
        let probe = async {
            wait_for_ready.await.expect("shell wrote both streams");
            let before_cutoff = cutoff - TICK;
            // The checkpoint forces the timer driver to process the advance.
            let checkpoint = tokio::time::sleep_until(before_cutoff - TICK);
            let before_limit = limit.checked_sub(TICK).expect("deadline exceeds one tick");
            tokio::join!(checkpoint, tokio::time::advance(before_limit));
            tokio::task::yield_now().await;
            std::fs::write(fixture.join("probe"), "").expect("probe the running shell");
            wait_for_alive.await.expect("shell acknowledged the probe");
            assert_eq!(tokio::time::Instant::now(), before_cutoff);
        };
        tokio::select! {
            biased;
            _ = &mut run => panic!("shell settled before its deadline"),
            () = probe => {},
        }
        tokio::time::advance(TICK * 2).await;
        let result = run.await;
        assert_eq!(tokio::time::Instant::now(), cutoff + TICK);
        result
    };
    let result = tokio::select! {
        biased;
        status = &mut watchdog => panic!("shell fixture watchdog ended early: {status:?}"),
        result = run_at_cutoff => result,
    };
    drop(finished);
    watchdog.await.expect("shell fixture watchdog stopped");
    result
}
