use super::capture::{Capture, MAX_VERIFIED_LINE_BYTES, VerifiedLinePrefix};
use super::*;
use rstest::rstest;

async fn capture(input: &[u8], cap: usize) -> Capture {
    let (_tx, rx) = watch::channel(PipeState::default());
    read_with_capture(input, cap, 0, rx, None)
        .await
        .expect("read succeeds")
        .prefix
}

// "a" + "é" (2 bytes) + "€" (3) + "😀" (4) + "b" = 11 bytes.
#[rstest]
#[case(1, "a")]
#[case(2, "a")]
#[case(3, "aé")]
#[case(4, "aé")]
#[case(5, "aé")]
#[case(6, "aé€")]
#[case(7, "aé€")]
#[case(8, "aé€")]
#[case(9, "aé€")]
#[case(10, "aé€😀")]
#[case(11, "aé€😀b")]
#[tokio::test]
async fn truncation_lands_on_a_char_boundary(#[case] cap: usize, #[case] expected: &str) {
    let text = "aé€😀b";
    let got = capture(text.as_bytes(), cap).await;
    assert_eq!(got.total, text.len(), "total counts every byte written");
    assert_eq!(
        std::str::from_utf8(&got.bytes).expect("valid UTF-8"),
        expected
    );
}

#[tokio::test]
async fn stray_continuation_bytes_are_not_eaten() {
    let got = capture(&[0x80; 16], 8).await;
    assert_eq!(got.bytes, [0x80; 8]);
}

#[cfg(unix)]
#[rstest]
#[case(false, 16, 0)]
#[case(false, 17, 0)]
#[case(true, 16, 0)]
#[case(true, 17, 0)]
#[case(false, 16, 4)]
#[case(false, 17, 4)]
#[case(true, 16, 4)]
#[case(true, 17, 4)]
#[tokio::test]
async fn real_child_reports_exact_per_stream_boundaries(
    #[case] on_stderr: bool,
    #[case] size: usize,
    #[case] tail_cap: usize,
) {
    let payload = "x".repeat(size);
    let script = if on_stderr {
        "printf %s \"$1\" >&2"
    } else {
        "printf %s \"$1\""
    };
    let mut child = Command::new("/bin/sh");
    child.args(["-c", script, "fixture", &payload]);
    let Finished::Exited(done) = ChildGuard::spawn(&mut child, None)
        .unwrap()
        .run_with_capture(
            16,
            Some(Duration::from_secs(5)),
            CaptureOptions {
                tail_cap,
                require_natural_eof: true,
                ..CaptureOptions::default()
            },
        )
        .await
        .unwrap()
    else {
        panic!("fixture timed out")
    };
    let (stream, other) = if on_stderr {
        (done.stderr, done.stdout)
    } else {
        (done.stdout, done.stderr)
    };
    assert!(done.status.success());
    assert!(other.is_complete());
    assert_eq!(other.prefix.total, 0);
    assert_eq!(other.gap(), 0..0);
    assert_eq!(stream.prefix.total, size);
    assert_eq!(stream.prefix.bytes, b"xxxxxxxxxxxxxxxx");
    assert!(stream.reached_eof);
    let tail_len = usize::from(size > 16 && tail_cap > 0);
    assert_eq!(stream.tail, &b"x"[..tail_len]);
    assert_eq!(stream.gap(), 16..size - tail_len);
    assert_eq!(stream.is_complete(), size == 16 || tail_cap > 0);
}

#[tokio::test]
async fn retained_tail_starts_at_utf8_boundary_and_tracks_gap() {
    let (_tx, rx) = watch::channel(PipeState::default());
    let stream = read_with_capture("aé😀€z".as_bytes(), 2, 3, rx, None)
        .await
        .unwrap();
    assert_eq!(stream.prefix.bytes, b"a");
    assert_eq!(stream.tail, b"z");
    assert_eq!(stream.gap(), 1..10);
    assert_eq!(stream.prefix.total, 11);
    assert!(!stream.is_complete());
}

#[rstest]
#[case(b"warning\n")]
#[case(b"progress \xff\n")]
#[case(&[b'x'; MAX_VERIFIED_LINE_BYTES + 1])]
fn line_prefix_proof_stops_at_first_unverified_line(#[case] unverified: &[u8]) {
    let mut prefix = VerifiedLinePrefix {
        accepts: |line| line.starts_with("progress ") || line.starts_with('x'),
        pending: Some(Vec::new()),
        end: 0,
    };
    prefix.observe(b"progress fir");
    assert_eq!(prefix.end, 0);
    prefix.observe(b"st\nprogress second\n");
    let verified_end = b"progress first\nprogress second\n".len();
    assert_eq!(prefix.end, verified_end);
    prefix.observe(unverified);
    prefix.observe(b"progress third\n");
    assert_eq!(prefix.end, verified_end);
}

#[cfg(unix)]
#[rstest]
#[case("printf complete; exec 1>&-; printf partial >&2; exec sleep 30", false)]
#[case("printf complete >&2; exec 2>&-; printf partial; exec sleep 30", true)]
#[tokio::test]
async fn timeout_preserves_eof_of_pipe_closed_before_teardown(
    #[case] script: &str,
    #[case] closed_stderr: bool,
) {
    let mut child = Command::new("/bin/sh");
    child.args(["-c", script]);
    let Finished::TimedOut { stdout, stderr } = ChildGuard::spawn(&mut child, None)
        .unwrap()
        .run_with_capture(
            16,
            Some(Duration::from_secs(1)),
            CaptureOptions {
                require_natural_eof: true,
                ..CaptureOptions::default()
            },
        )
        .await
        .unwrap()
    else {
        panic!("fixture exited before the deadline")
    };
    let (closed, open) = if closed_stderr {
        (stderr, stdout)
    } else {
        (stdout, stderr)
    };
    assert_eq!(closed.prefix.bytes, b"complete");
    assert_eq!(closed.gap(), 8..8);
    assert!(closed.is_complete());
    assert_eq!(open.prefix.bytes, b"partial");
    assert_eq!(open.gap(), 7..7);
    assert!(!open.reached_eof);
    assert!(!open.is_complete());
}

#[tokio::test]
async fn forced_drain_stop_is_incomplete_without_a_known_gap() {
    let (mut producer, reader) = tokio::io::duplex(32);
    producer.write_all(b"prefix").await.unwrap();
    let (_tx, rx) = watch::channel(PipeState {
        stop: true,
        ..PipeState::default()
    });
    let stream = read_with_capture(reader, 16, 0, rx, None).await.unwrap();
    assert_eq!(stream.prefix.bytes, b"prefix");
    assert_eq!(stream.prefix.total, 6);
    assert_eq!(stream.gap(), 6..6);
    assert!(!stream.reached_eof);
    assert!(!stream.is_complete());
}

#[cfg(unix)]
#[tokio::test]
async fn leader_exit_preserves_only_eof_observed_before_group_cleanup() {
    let mut child = Command::new("/bin/sh");
    child.args([
        "-c",
        "printf complete >&2; exec 2>&-; printf partial; sleep 30 &",
    ]);
    let Finished::Exited(done) = ChildGuard::spawn(&mut child, None)
        .unwrap()
        .run_with_capture(
            16,
            Some(Duration::from_secs(5)),
            CaptureOptions {
                require_natural_eof: true,
                ..CaptureOptions::default()
            },
        )
        .await
        .unwrap()
    else {
        panic!("fixture leader timed out");
    };
    assert!(done.status.success());
    assert_eq!(done.stderr.prefix.bytes, b"complete");
    assert!(done.stderr.is_complete());
    assert_eq!(done.stdout.prefix.bytes, b"partial");
    assert!(done.stdout.gap().is_empty());
    assert!(!done.stdout.is_complete());
}

#[cfg(unix)]
#[tokio::test]
async fn forced_drain_preserves_a_reader_joined_before_its_sibling() {
    let mut child = Command::new("/bin/sh");
    child.args(["-c", "exit 0"]);
    let mut guard = ChildGuard::spawn(&mut child, None).unwrap();
    let (mut producer, reader) = tokio::io::duplex(32);
    producer.write_all(b"prefix").await.unwrap();
    let (state_tx, state_rx) = watch::channel(PipeState::default());
    let stdout_task = tokio::spawn(read_with_capture(
        b"complete".as_slice(),
        16,
        0,
        state_rx.clone(),
        None,
    ));
    let stderr_task = tokio::spawn(read_with_capture(reader, 16, 0, state_rx, None));
    // The synthetic writer survives group cleanup and forces the drain timeout.
    let (_, (stdout, stderr)) = guard
        .wait_and_drain(None, false, &state_tx, async {
            tokio::join!(stdout_task, stderr_task)
        })
        .await
        .unwrap();
    drop(producer);

    let stdout = join_reader(stdout, "stdout").unwrap();
    let stderr = join_reader(stderr, "stderr").unwrap();
    assert_eq!(stdout.prefix.bytes, b"complete");
    assert!(stdout.is_complete());
    assert_eq!(stderr.prefix.bytes, b"prefix");
    assert!(!stderr.is_complete());
}
